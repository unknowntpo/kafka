/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.RecordDeserializationException.DeserializationExceptionOrigin;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;

import org.slf4j.Logger;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@link CompletedFetch} represents a {@link RecordBatch batch} of {@link Record records} that was returned from the
 * broker via a {@link FetchRequest}. It contains logic to maintain state between calls to
 * {@link #fetchRecords(FetchConfig, Deserializers, int)}.
 *
 * <p>The records may be decoded ahead of the application thread by a {@link FetchPredecoder} thread, see
 * {@link #predecode(FetchConfig, Deserializers, BufferSupplier, DecodedBytesLimit)}. The decode state (the iterators, the current
 * batch and record, the offsets of the decode, the kept error and the decoded records) is used by one thread at a
 * time, the owner. The owner changes only through {@code owner}, which also makes the writes of the old owner
 * visible to the new one. The application thread reads its own copy of the position ({@code appNextFetchOffset},
 * {@code appLastEpoch} and {@code appExhausted}), so it never reads the decode state while a decoder writes it.
 */
public class CompletedFetch {

    private static final long RESERVE_STEP_BYTES = 64 * 1024;
    /**
     * An estimate of the memory that a decoded record needs beside its key and value, with 64-bit pointers that are
     * compressed: the ConsumerRecord (72 bytes), its RecordHeaders (24), the headers and the padding of two arrays (40),
     * and its places in the lists of this class.
     */
    static final int RECORD_OVERHEAD_BYTES = 160;
    /** The same for each header of a record. */
    static final int HEADER_OVERHEAD_BYTES = 160;
    /** A batch that is larger than this when it is decompressed is decompressed in parts. */
    static final int MAX_DECOMPRESSION_ARRAY_BYTES = 1024 * 1024;

    final TopicPartition partition;
    final FetchResponseData.PartitionData partitionData;

    private final Logger log;
    private final ConsumerSubscriptionState subscriptions;
    private final BufferSupplier decompressionBufferSupplier;
    private Iterator<? extends RecordBatch> batches;
    private final Set<Long> abortedProducerIds;
    private PriorityQueue<FetchResponseData.AbortedTransaction> abortedTransactions;
    private final FetchMetricsAggregator metricAggregator;

    private int recordsRead;
    private int bytesRead;
    private RecordBatch currentBatch;
    private Record lastRecord;
    private CloseableIterator<Record> records;
    // True if the records of magic v2 batches may be read into one reused Record, see fetchRecords
    private boolean reuseRecords;
    // The array that compressed batches of this fetch are decompressed into, when nothing points into it any more
    private byte[] decompressionArray;
    private Exception cachedRecordException = null;
    private boolean corruptLastRecord = false;
    private long nextFetchOffset;
    private Optional<Integer> lastEpoch;
    // Set by the thread that drains this fetch. A running decode stops at the next record when it sees it.
    private volatile boolean isConsumed = false;
    private boolean exhausted = false;
    private boolean initialized = false;
    private boolean metricsRecorded = false;

    // The owner of the decode state: nobody yet (IDLE), a decoder thread (DECODING), the application thread
    // after a decoder has finished (DONE), the application thread (APP), or a decoder thread that must clean up,
    // because this fetch was drained while it was decoded (DROPPED).
    private static final int IDLE = 0;
    private static final int DECODING = 1;
    private static final int DONE = 2;
    private static final int APP = 3;
    private static final int DROPPED = 4;
    private final AtomicInteger owner = new AtomicInteger(IDLE);
    // The response that this fetch is a part of. Null until it is known.
    private volatile FetchedResponse response;
    // True until this fetch has released its part of the response
    private boolean holdsResponse;
    // Null until this fetch is in a fetch buffer
    private volatile FetchBufferStats stats;
    // Removes this fetch from the queue of the decoder threads. Null if it was never queued.
    private volatile Runnable queuedDecodeCancellation;
    // Called when a running decode is done. Null if nobody waits for it.
    private volatile Runnable decodeDoneListener;
    // Records decoded by a decoder thread and not yet handed out, in pages of at most max.poll.records. Each page is
    // a list of its own, so a page that the application keeps does not keep the others. Null when there are none.
    private ArrayDeque<List<ConsumerRecord<?, ?>>> predecoded;
    // The number of records of the first page that were already handed out
    private int predecodedPagePos;
    // The number of records that the decoder decoded
    private int predecodedCount;
    // predecodedBytes[i] is the value of bytesRead after the decoder decoded its record number i
    private int[] predecodedBytes;
    // predecodedHeaderMemory[i] is the part of decodedMemory that is for headers, after record number i. Null if no
    // record has headers.
    private int[] predecodedHeaderMemory;
    // The estimated memory of all records that the decoder decoded
    private int decodedMemory;
    // What a decoded record counts in addition to its size
    private int recordOverhead = RECORD_OVERHEAD_BYTES;
    // The decompression array that is in decodedMemory already, because a header points into it
    private byte[] countedArray;
    // The bytes reserved for the predecoded records that were not handed out yet
    private long reservedBytes;
    private DecodedBytesLimit decodedBytesLimit;
    // True if the current batch is read again from nextFetchOffset: a decoder stopped inside it and closed its records, or
    // a record was read and then failed.
    private boolean reopenCurrentBatch;
    // The number of predecoded records already handed out. Only the application thread uses it.
    private int predecodedPos;
    // An error that is not a KafkaException, such as an Error, found by a decoder thread. It is a RuntimeException
    // or an Error. The application thread throws it when it reaches that record, as it would have if it had decoded
    // the records itself.
    private Throwable deferredException;
    // The position as the application thread sees it. These lag behind the decode state while predecoded
    // records wait. Only the application thread uses them, after the constructor.
    // The network thread reads the offset too, to find data that will never be returned.
    private volatile long appNextFetchOffset;
    private Optional<Integer> appLastEpoch = Optional.empty();
    private boolean appExhausted;

    // The buffer of the response may go back to the pool only if no object that outlives this fetch points into
    // it: no record, header or exception that was handed out. Records decoded by the reusing iterator keep
    // copies of their key and value, but their headers point into the records. Records of the streaming iterator
    // may point into the response with their key, value and headers.
    //
    // True once something that was handed out may point into the bytes of the response. Only the thread that
    // reads the records uses it.
    private boolean responseMayBeReferenced;
    // True once the application thread has taken all records and nothing that was handed out points into the
    // response. It is set by the application thread and read by the thread that drains this fetch, which at close
    // is the network thread, so it is volatile.
    private volatile boolean responseReusable;
    // Gives the buffer of the response back to the pool. Null if the response is not from a pool.
    private ReceiveBufferPool.Lease receiveLease;

    /** The offset right after the last batch of this response. A prefetch for this partition continues here. */
    final long prefetchOffset;
    /** The size of the records of this response. It counts against the prefetch limit while they are buffered. */
    final int sizeInBytes;
    /** True if the next fetch for this partition may be sent before this response has been consumed. */
    final boolean prefetchEligible;

    CompletedFetch(Logger log,
                   ConsumerSubscriptionState subscriptions,
                   BufferSupplier decompressionBufferSupplier,
                   TopicPartition partition,
                   FetchResponseData.PartitionData partitionData,
                   FetchMetricsAggregator metricAggregator,
                   Long fetchOffset) {
        this.log = log;
        this.subscriptions = subscriptions;
        this.decompressionBufferSupplier = decompressionBufferSupplier;
        this.partition = partition;
        this.partitionData = partitionData;
        this.metricAggregator = metricAggregator;
        this.batches = FetchResponse.recordsOrFail(partitionData).batches().iterator();
        this.nextFetchOffset = fetchOffset;
        this.appNextFetchOffset = fetchOffset;
        this.lastEpoch = Optional.empty();
        this.abortedProducerIds = new HashSet<>();
        this.abortedTransactions = abortedTransactions(partitionData);

        Records fetchedRecords = FetchResponse.recordsOrFail(partitionData);
        long endOffset = fetchOffset;
        boolean scanned = true;
        try {
            for (RecordBatch batch : fetchedRecords.batches())
                endOffset = batch.nextOffset();
        } catch (RuntimeException e) {
            // Invalid data must be reported to the application when it is consumed, so it is not raised here.
            // No prefetch is sent past data that cannot be scanned.
            scanned = false;
        }
        this.prefetchOffset = endOffset;
        this.sizeInBytes = fetchedRecords.sizeInBytes();
        this.prefetchEligible = scanned
                && partitionData.errorCode() == Errors.NONE.code()
                && endOffset > fetchOffset
                && !FetchResponse.isPreferredReplica(partitionData)
                && !FetchResponse.isDivergingEpoch(partitionData);
    }

    long nextFetchOffset() {
        return appNextFetchOffset;
    }

    Optional<Integer> lastEpoch() {
        return appLastEpoch;
    }

    /**
     * Makes this fetch a part of the response. The part is released when nothing reads this fetch any more. Called
     * once, before the fetch is shared with other threads.
     */
    void setResponse(FetchedResponse response) {
        synchronized (this) {
            this.response = response;
            this.holdsResponse = true;
        }
    }

    FetchedResponse response() {
        return response;
    }

    /** Called before the fetch is shared with other threads. A fetch without a response gets one of its own. */
    void countIn(UndeliveredLimit limit) {
        this.stats = limit.stats();
        if (response == null)
            setResponse(limit.received(-1, sizeInBytes, 1));
    }

    boolean isInitialized() {
        return initialized;
    }

    void setInitialized() {
        this.initialized = true;
    }

    public boolean isConsumed() {
        return isConsumed;
    }

    boolean isExhausted() {
        return appExhausted;
    }

    /**
     * Makes this fetch one part of the response that the lease tracks. Call it before the fetch is shared with
     * other threads. {@link #drain()} releases the part.
     *
     * @param responseBytes the bytes of the records of this fetch, which are part of the response
     */
    void receiveLease(ReceiveBufferPool.Lease lease, ByteBuffer responseBytes) {
        lease.attach(responseBytes);
        synchronized (this) {
            this.receiveLease = lease;
        }
    }


    /**
     * After each partition is parsed, we update the current metric totals with the total bytes
     * and number of records parsed. After all partitions have reported, we write the metric. Only the first call for
     * this partition counts.
     */
    void recordAggregatedMetrics(int bytes, int records) {
        if (metricsRecorded)
            return;
        metricsRecorded = true;
        metricAggregator.record(partition, bytes, records);
    }

    /**
     * Draining a {@link CompletedFetch} will signal that the data has been consumed and the underlying resources
     * are closed. This is somewhat analogous to {@link Closeable#close() closing}, though no error will result if a
     * caller invokes {@link #fetchRecords(FetchConfig, Deserializers, int)}; an empty {@link List list} will be
     * returned instead.
     *
     * <p>If a decoder thread is decoding this fetch, this does not wait for it. The decoder stops at the next record
     * and then closes the resources, so the response does not go back to the pool while the decoder reads it.
     */
    void drain() {
        if (!isConsumed) {
            // Set first, so that a running decode stops at the next record.
            this.isConsumed = true;
            while (!takeOwnership()) {
                if (owner.compareAndSet(DECODING, DROPPED)) {
                    // no record of a fetch that is still being decoded was handed out
                    recordAggregatedMetrics(0, 0);
                    return;
                }
                // another thread has dropped it at the same moment
                if (owner.get() == DROPPED)
                    return;
            }
            closeDecodeState();
            if (predecodedCount > 0) {
                // Count only the records that were handed out, as if the application thread had decoded them.
                recordsRead = predecodedPos;
                bytesRead = predecodedPos == 0 ? 0 : predecodedBytes[predecodedPos - 1];
                dropPredecoded();
            }
            recordAggregatedMetrics(bytesRead, recordsRead);

            // we move the partition to the end if we received some bytes. This way, it's more likely that partitions
            // for the same topic can remain together (allowing for more efficient serialization).
            if (bytesRead > 0)
                subscriptions.movePartitionToEnd(partition);
        }
    }

    // Called by the owner of the decode state.
    private void dropPredecoded() {
        predecoded = null;
        predecodedBytes = null;
        predecodedHeaderMemory = null;
        decodedMemory = 0;
        predecodedCount = 0;
        releaseReservedBytes(reservedBytes);
    }

    // Called by the owner of the decode state.
    private void releaseReservedBytes(long bytes) {
        if (bytes > 0) {
            reservedBytes -= bytes;
            // first, because another decoder may reserve and count these bytes as soon as they are released
            if (stats != null)
                stats.removeDecoded(bytes);
            decodedBytesLimit.release(bytes);
        }
    }

    // Called by the owner of the decode state.
    private void closeDecodeState() {
        try {
            maybeCloseRecordStream();
        } finally {
            cachedRecordException = null;
            deferredException = null;
            releaseReservedBytes(reservedBytes);
            releaseResponse();
        }
    }

    /**
     * Makes the calling thread the owner of the decode state, unless a decoder thread is using it. This never waits.
     *
     * @return false if a decoder thread is decoding this fetch, or cleans it up because it was drained
     */
    private boolean takeOwnership() {
        if (owner.compareAndSet(IDLE, APP)) {
            Runnable cancellation = queuedDecodeCancellation;
            if (cancellation != null)
                cancellation.run();
            return true;
        }
        int current = owner.get();
        return current == DONE || current == APP;
    }

    /**
     * Makes the calling thread the owner of the decode state, unless a decoder thread is decoding this fetch.
     *
     * @param onDecodeDone called on the decoder thread when the decode is done, if this returns false. It may also be
     *                     called if this returns true.
     */
    boolean takeOwnershipOrNotify(Runnable onDecodeDone) {
        if (takeOwnership())
            return true;
        decodeDoneListener = onDecodeDone;
        // The decode may have ended before the listener was set.
        return takeOwnership();
    }

    /**
     * Sets what removes this fetch from the queue of the decoder threads. It runs when another thread takes or drops
     * this fetch before a decoder has started on it.
     */
    void setQueuedDecodeCancellation(Runnable cancellation) {
        this.queuedDecodeCancellation = cancellation;
    }

    boolean isBeingDecoded() {
        return owner.get() == DECODING;
    }

    boolean isWaitingForDecoder() {
        return owner.get() == IDLE;
    }

    /**
     * Decodes all records of this fetch on the calling decoder thread, unless another thread has already started
     * on it. An error is not raised here. It is kept, and the application thread raises it when it reaches that
     * record, as if it had decoded the records itself. The decode stops early when this fetch is drained or the
     * decoder thread is interrupted, or when the next record does not fit into the limit of decoded bytes. In the
     * last two cases the application thread decodes the remaining records.
     *
     * @param bufferSupplier the decompression buffers to use; several decoder threads may use it at once
     * @param limit the limit that all decoder threads of the consumer share
     */
    <K, V> void predecode(FetchConfig fetchConfig, Deserializers<K, V> deserializers, BufferSupplier bufferSupplier,
                          DecodedBytesLimit limit) {
        ArrayDeque<List<ConsumerRecord<?, ?>>> pages = new ArrayDeque<>();
        if (!owner.compareAndSet(IDLE, DECODING))
            return;
        try {
            decodedBytesLimit = limit;
            // Measurement switch: a larger value lets fewer records of a deserializer of the user wait for poll().
            recordOverhead = deserializers.simple() ? RECORD_OVERHEAD_BYTES
                    : Integer.getInteger("c3x.customRecordOverhead", RECORD_OVERHEAD_BYTES);
            predecoded = pages;
            decode(fetchConfig, deserializers, bufferSupplier, Integer.MAX_VALUE, true, Collections.emptyList());
            closeUnfinishedBatch();
        } finally {
            if (predecodedCount == 0)
                predecoded = null;
            // what was reserved but not used
            releaseReservedBytes(reservedBytes - decodedMemory);
            // hands the decode state to the application thread
            if (owner.compareAndSet(DECODING, DONE)) {
                Runnable listener = decodeDoneListener;
                if (listener != null)
                    listener.run();
            } else {
                dropPredecoded();
                closeDecodeState();
            }
        }
    }

    /**
     * Closes the records of the batch that a decoder did not finish, so that a fetch that waits for the application
     * thread holds no decompression array. After an error the records stay open, because the application thread may
     * read the failed record again.
     */
    private void closeUnfinishedBatch() {
        if (cachedRecordException != null || deferredException != null || corruptLastRecord)
            return;
        reopenCurrentBatch = records != null;
        try {
            maybeCloseRecordStream();
        } catch (RuntimeException | Error e) {
            deferredException = e;
        }
        // both may keep the decompression array alive
        lastRecord = null;
        decompressionArray = null;
        countedArray = null;
    }

    /**
     * Called on the application thread when it sets this fetch aside, because the partition is paused. The partition
     * may stay paused for long, so this fetch gives up the memory that it can get back without a new fetch: the array
     * of the batch that is read, and the decoded records if other partitions need their room.
     */
    void setAside(boolean decodedRoomNeeded) {
        int current = owner.get();
        if (isConsumed || (current != DONE && current != APP))
            return;
        if (predecoded == null) {
            if (records != null)
                closeUnfinishedBatch();
        } else if (decodedRoomNeeded) {
            undecode();
        }
    }

    // Goes back to the position of the application thread, which then decodes the records that were not handed out.
    private void undecode() {
        if (stats != null)
            stats.pausedUndecodeCount.incrementAndGet();
        if (records != null) {
            records.close();
            records = null;
        }
        recordsRead = predecodedPos;
        bytesRead = predecodedPos == 0 ? 0 : predecodedBytes[predecodedPos - 1];
        predecodedPos = 0;
        predecodedPagePos = 0;
        dropPredecoded();
        batches = FetchResponse.recordsOrFail(partitionData).batches().iterator();
        abortedProducerIds.clear();
        abortedTransactions = abortedTransactions(partitionData);
        currentBatch = null;
        lastRecord = null;
        decompressionArray = null;
        countedArray = null;
        reopenCurrentBatch = false;
        cachedRecordException = null;
        deferredException = null;
        corruptLastRecord = false;
        exhausted = false;
        nextFetchOffset = appNextFetchOffset;
        lastEpoch = appLastEpoch;
    }

    // Called by the application thread when it owns the decode state.
    private void syncAppView() {
        appNextFetchOffset = nextFetchOffset;
        appLastEpoch = lastEpoch;
        appExhausted = exhausted;
        if (exhausted)
            responseReusable = !responseMayBeReferenced;
    }

    /**
     * Releases the part of this fetch in the lease of the response. The buffer of the response may then go back to
     * the pool, but only if all records of this fetch were read and none of them points into the buffer. A fetch
     * that is dropped before its end, for example after a seek or when its partition is revoked, keeps the buffer
     * out of the pool, because it is hard to prove that no record handed out points into it.
     */
    private void releaseResponse() {
        ReceiveBufferPool.Lease lease;
        boolean held;
        // Under a lock, so that the part is released only once, whatever thread drains this fetch.
        synchronized (this) {
            lease = receiveLease;
            receiveLease = null;
            held = holdsResponse;
            holdsResponse = false;
        }
        if (held)
            response.release();
        if (lease != null) {
            if (!responseReusable)
                lease.taint();
            lease.release();
            // The buffer may now hold another response. A read of these fields by mistake fails here instead of
            // reading the bytes of that response. A drained fetch returns no records, so nothing reads them.
            currentBatch = null;
            lastRecord = null;
        }
    }

    private void maybeEnsureValid(FetchConfig fetchConfig, RecordBatch batch) {
        if (fetchConfig.checkCrcs && batch.magic() >= RecordBatch.MAGIC_VALUE_V2) {
            try {
                batch.ensureValid();
            } catch (CorruptRecordException e) {
                throw new KafkaException("Record batch for partition " + partition + " at offset " +
                        batch.baseOffset() + " is invalid, cause: " + e.getMessage());
            }
        }
    }

    private void maybeEnsureValid(FetchConfig fetchConfig, Record record) {
        if (fetchConfig.checkCrcs) {
            try {
                record.ensureValid();
            } catch (CorruptRecordException e) {
                throw new KafkaException("Record for partition " + partition + " at offset " + record.offset()
                        + " is invalid, cause: " + e.getMessage());
            }
        }
    }

    private void maybeCloseRecordStream() {
        if (records != null) {
            if (records instanceof DefaultRecordBatch.ReusingRecordIterator) {
                // The records handed out keep only copies of their key and value, but their headers point into
                // the decompression array, so it is used again only if no record had headers.
                DefaultRecordBatch.ReusingRecordIterator iterator = (DefaultRecordBatch.ReusingRecordIterator) records;
                // A larger array was needed for one large record.
                byte[] array = iterator.decompressionArray();
                if (array != null)
                    decompressionArray = iterator.readHeaders() || array.length > MAX_DECOMPRESSION_ARRAY_BYTES ? null : array;
                // Without compression, the headers point into the response itself.
                else if (iterator.readHeaders())
                    responseMayBeReferenced = true;
            }
            records.close();
            records = null;
        }
    }

    private Record nextFetchedRecord(FetchConfig fetchConfig, BufferSupplier bufferSupplier) {
        while (true) {
            if (reopenCurrentBatch) {
                // The records before nextFetchOffset are skipped below.
                reopenCurrentBatch = false;
                maybeCloseRecordStream();
                openCurrentBatch(bufferSupplier);
            }
            if (records == null || !records.hasNext()) {
                maybeCloseRecordStream();

                if (!batches.hasNext()) {
                    // Message format v2 preserves the last offset in a batch even if the last record is removed
                    // through compaction. By using the next offset computed from the last offset in the batch,
                    // we ensure that the offset of the next fetch will point to the next batch, which avoids
                    // unnecessary re-fetching of the same batch (in the worst case, the consumer could get stuck
                    // fetching the same batch repeatedly).
                    if (currentBatch != null)
                        nextFetchOffset = currentBatch.nextOffset();
                    exhausted = true;
                    return null;
                }

                currentBatch = batches.next();
                lastEpoch = maybeLeaderEpoch(currentBatch.partitionLeaderEpoch());
                maybeEnsureValid(fetchConfig, currentBatch);

                if (fetchConfig.isolationLevel == IsolationLevel.READ_COMMITTED && currentBatch.hasProducerId()) {
                    // remove from the aborted transaction queue all aborted transactions which have begun
                    // before the current batch's last offset and add the associated producerIds to the
                    // aborted producer set
                    consumeAbortedTransactionsUpTo(currentBatch.lastOffset());

                    long producerId = currentBatch.producerId();
                    if (containsAbortMarker(currentBatch)) {
                        abortedProducerIds.remove(producerId);
                    } else if (isBatchAborted(currentBatch)) {
                        log.debug("Skipping aborted record batch from partition {} with producerId {} and " +
                                        "offsets {} to {}",
                                partition, producerId, currentBatch.baseOffset(), currentBatch.lastOffset());
                        nextFetchOffset = Math.max(nextFetchOffset, currentBatch.nextOffset());
                        continue;
                    }
                }

                // Only after undecode() there are batches of which all records were handed out.
                if (currentBatch.lastOffset() < nextFetchOffset)
                    continue;

                openCurrentBatch(bufferSupplier);
            } else {
                Record record = records.next();
                // skip any records out of range
                if (record.offset() >= nextFetchOffset) {
                    // we only do validation when the message should not be skipped.
                    maybeEnsureValid(fetchConfig, record);

                    // control records are not returned to the user
                    if (!currentBatch.isControlBatch()) {
                        return record;
                    } else {
                        // Increment the next fetch offset when we skip a control batch.
                        nextFetchOffset = record.offset() + 1;
                    }
                }
            }
        }
    }

    private void openCurrentBatch(BufferSupplier bufferSupplier) {
        // For magic v2 data batches, read the records without creating any object for each record
        if (reuseRecords && currentBatch instanceof DefaultRecordBatch && !currentBatch.isControlBatch()) {
            records = ((DefaultRecordBatch) currentBatch).reusingIterator(bufferSupplier, decompressionArray, MAX_DECOMPRESSION_ARRAY_BYTES);
            // the iterator owns the array until it is closed
            decompressionArray = null;
        } else {
            // The records of this iterator, and their headers, may point into the response.
            responseMayBeReferenced = true;
            records = currentBatch.streamingIterator(bufferSupplier);
        }
    }

    /**
     * The {@link RecordBatch batch} of {@link Record records} is converted to a {@link List list} of
     * {@link ConsumerRecord consumer records} and returned. {@link BufferSupplier Decompression} and
     * {@link Deserializer deserialization} of the {@link Record record's} key and value are performed in
     * this step.
     *
     * @param fetchConfig {@link FetchConfig Configuration} to use
     * @param deserializers {@link Deserializer}s to use to convert the raw bytes to the expected key and value types
     * @param maxRecords The number of records to return; the number returned may be {@code 0 <= maxRecords}
     * @return {@link ConsumerRecord Consumer records}, empty while a decoder thread is decoding this fetch, see
     *         {@link #takeOwnershipOrNotify(Runnable)}
     */
    <K, V> List<ConsumerRecord<K, V>> fetchRecords(FetchConfig fetchConfig,
                                                   Deserializers<K, V> deserializers,
                                                   int maxRecords) {
        if (!takeOwnership())
            return Collections.emptyList();
        List<ConsumerRecord<K, V>> records = new ArrayList<>();
        if (predecoded != null && !isConsumed) {
            if (maxRecords <= 0)
                return Collections.emptyList();
            records = takePredecoded(maxRecords);
            int memoryBefore = predecodedMemory(predecodedPos);
            predecodedPos += records.size();
            releaseReservedBytes(predecodedMemory(predecodedPos) - memoryBefore);
            if (predecodedPos < predecodedCount) {
                ConsumerRecord<K, V> last = records.get(records.size() - 1);
                appNextFetchOffset = last.offset() + 1;
                appLastEpoch = last.leaderEpoch();
                return records;
            }
            dropPredecoded();
            // The next call raises the error of a corrupt record. Any other error ends this call, see below.
            if (records.size() == maxRecords || (corruptLastRecord && deferredException == null)) {
                syncAppView();
                return records;
            }
        }
        // This call goes on where the decoder stopped. If it fails, the caller has not seen the records above, and
        // fetches them again.
        int bytesBefore = bytesRead;
        try {
            return decode(fetchConfig, deserializers, decompressionBufferSupplier, maxRecords - records.size(), false, records);
        } finally {
            if (stats != null)
                stats.applicationDecodedBytes.addAndGet(bytesRead - bytesBefore);
            // A drained fetch keeps the position the application thread had, not where a decoder stopped.
            if (!isConsumed)
                syncAppView();
        }
    }

    /**
     * Takes up to {@code maxRecords} records. A whole page is taken as it is. After a part of a page was taken, the
     * records of a poll are in two pages. They are copied into one list, so that the caller does not have to come back
     * for the second part.
     */
    private <K, V> List<ConsumerRecord<K, V>> takePredecoded(int maxRecords) {
        int count = Math.min(maxRecords, predecodedCount - predecodedPos);
        if (predecodedPagePos == 0 && predecoded.element().size() == count)
            return pageOf(predecoded.remove());
        List<ConsumerRecord<K, V>> records = new ArrayList<>(count);
        while (records.size() < count) {
            List<ConsumerRecord<K, V>> page = pageOf(predecoded.element());
            int end = Math.min(predecodedPagePos + count - records.size(), page.size());
            records.addAll(page.subList(predecodedPagePos, end));
            predecodedPagePos = end;
            if (end == page.size()) {
                predecoded.remove();
                predecodedPagePos = 0;
            }
        }
        return records;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <K, V> List<ConsumerRecord<K, V>> pageOf(List<ConsumerRecord<?, ?>> page) {
        return (List) page;
    }

    // Called on a decoder thread.
    private void addPredecoded(ConsumerRecord<?, ?> record, long memory, int maxPageSize) {
        decodedMemory += (int) memory;
        if (lastRecord.headers().length > 0)
            countedArray = decompressionArrayInUse();
        List<ConsumerRecord<?, ?>> page = predecoded.peekLast();
        if (page == null || page.size() >= maxPageSize) {
            // A fetch that fills one page often fills the next one too.
            page = page == null ? new ArrayList<>() : new ArrayList<>(maxPageSize);
            predecoded.addLast(page);
        }
        page.add(record);
        if (predecodedBytes == null) {
            predecodedBytes = new int[64];
        } else if (predecodedCount == predecodedBytes.length) {
            predecodedBytes = Arrays.copyOf(predecodedBytes, predecodedCount * 2);
            if (predecodedHeaderMemory != null)
                predecodedHeaderMemory = Arrays.copyOf(predecodedHeaderMemory, predecodedCount * 2);
        }
        predecodedBytes[predecodedCount++] = bytesRead;
        int headerMemory = decodedMemory - bytesRead - predecodedCount * recordOverhead;
        if (headerMemory > 0) {
            if (predecodedHeaderMemory == null)
                predecodedHeaderMemory = new int[predecodedBytes.length];
            predecodedHeaderMemory[predecodedCount - 1] = headerMemory;
        }
    }

    // The estimated memory of the first records that the decoder decoded
    private int predecodedMemory(int records) {
        if (records == 0)
            return 0;
        int headerMemory = predecodedHeaderMemory == null ? 0 : predecodedHeaderMemory[records - 1];
        return predecodedBytes[records - 1] + records * recordOverhead + headerMemory;
    }

    /**
     * Reserves the memory of the last record, in larger steps, because all decoder threads share the limit. Only a decoder
     * thread reserves.
     *
     * @return the memory, or -1 if there is no record or it does not fit into the limit
     */
    private long reserveMemory(boolean quiet) {
        if (lastRecord == null)
            return -1;
        if (!quiet)
            return 0;
        long memory = memoryOf(lastRecord);
        long missing = decodedMemory + memory - reservedBytes;
        if (missing <= 0)
            return memory;
        long step = Math.max(missing, RESERVE_STEP_BYTES);
        if (!decodedBytesLimit.tryReserve(step)) {
            step = missing;
            if (!decodedBytesLimit.tryReserve(step)) {
                if (stats != null)
                    stats.decodedLimitCount.incrementAndGet();
                return -1;
            }
        }
        reservedBytes += step;
        if (stats != null)
            stats.addDecoded(step);
        return memory;
    }

    /**
     * An estimate of the memory that the record needs when it is decoded. The headers of a record point into the array
     * that its batch was decompressed into, and keep it. The first record that does so counts with the whole array.
     */
    private long memoryOf(Record record) {
        long memory = record.sizeInBytes() + recordOverhead;
        int headers = record.headers().length;
        if (headers > 0) {
            memory += (long) headers * HEADER_OVERHEAD_BYTES;
            byte[] array = decompressionArrayInUse();
            if (array != null && array != countedArray)
                memory += array.length;
        }
        return memory;
    }

    // Null if the records are not read from such an array. Then their headers point into the response, which counts too.
    private byte[] decompressionArrayInUse() {
        return records instanceof DefaultRecordBatch.ReusingRecordIterator
                ? ((DefaultRecordBatch.ReusingRecordIterator) records).decompressionArray() : null;
    }

    /**
     * Decodes up to {@code maxRecords} records into {@code records}.
     *
     * @param bufferSupplier the decompression buffers to use
     * @param quiet true on a decoder thread: the records go to {@code predecoded} instead of {@code records}, the
     *              decode stops when this fetch is drained, the thread is interrupted or the limit of decoded bytes
     *              is reached, and an error is kept for the application thread instead of raised
     */
    private <K, V> List<ConsumerRecord<K, V>> decode(FetchConfig fetchConfig,
                                                     Deserializers<K, V> deserializers,
                                                     BufferSupplier bufferSupplier,
                                                     int maxRecords,
                                                     boolean quiet,
                                                     List<ConsumerRecord<K, V>> records) {
        throwKeptError();

        if (isConsumed)
            return Collections.emptyList();

        // The reused Record gives out buffers that are valid only until the next record. Only deserializers that
        // do not keep these buffers can use it.
        reuseRecords = deserializers.simple();

        try {
            for (int i = 0; i < maxRecords && !mustStopDecoding(quiet); i++) {
                // Only move to next record if there was no exception in the last fetch. Otherwise, we should
                // use the last record to do deserialization again.
                if (cachedRecordException == null) {
                    corruptLastRecord = true;
                    lastRecord = nextFetchedRecord(fetchConfig, bufferSupplier);
                    corruptLastRecord = false;
                }

                long memory = reserveMemory(quiet);
                if (memory < 0)
                    break;

                // lastEpoch is the leader epoch of the current batch, so all its records can share it
                TimestampType timestampType = currentBatch.timestampType();
                ConsumerRecord<K, V> record = parseRecord(deserializers, partition, lastEpoch, timestampType, lastRecord);
                recordsRead++;
                bytesRead += lastRecord.sizeInBytes();
                nextFetchOffset = lastRecord.offset() + 1;
                if (quiet)
                    addPredecoded(record, memory, fetchConfig.maxPollRecords);
                else
                    records.add(record);
                // In some cases, the deserialization may have thrown an exception and the retry may succeed,
                // we allow user to move forward in this case.
                cachedRecordException = null;
            }
        } catch (SerializationException se) {
            cachedRecordException = se;
            if (raise(records, quiet))
                throw se;
        } catch (KafkaException e) {
            cachedRecordException = e;
            if (raise(records, quiet))
                throw new KafkaException("Received exception when fetching the next record from " + partition
                        + ". If needed, please seek past the record to "
                        + "continue consumption.", e);
        } catch (RuntimeException | Error e) {
            // The record was read but not returned, so the next call reads it again.
            if (!corruptLastRecord)
                reopenCurrentBatch = true;
            if (!quiet)
                throw e;
            deferredException = e;
        } finally {
            // An error may hold parts of the record, so the response is not reused after one.
            if (cachedRecordException != null || corruptLastRecord)
                responseMayBeReferenced = true;
        }
        return records;
    }

    // Only a decoder thread stops early.
    private boolean mustStopDecoding(boolean quiet) {
        return quiet && (isConsumed || Thread.currentThread().isInterrupted());
    }

    /**
     * Throws the error that stopped the previous decode at the current record, if there is one.
     */
    private void throwKeptError() {
        // An error found by a decoder thread that is not a KafkaException, thrown as it was found.
        if (deferredException != null) {
            Throwable e = deferredException;
            deferredException = null;
            if (e instanceof Error)
                throw (Error) e;
            throw (RuntimeException) e;
        }

        // Error when fetching the next record before deserialization.
        if (corruptLastRecord)
            throw new KafkaException("Received exception when fetching the next record from " + partition
                    + ". If needed, please seek past the record to "
                    + "continue consumption.", cachedRecordException);
    }

    // An error is raised only on the application thread, and only if no record can be returned before it.
    private static boolean raise(List<?> records, boolean quiet) {
        return records.isEmpty() && !quiet;
    }

    /**
     * Parse the record entry, deserializing the key / value fields if necessary
     */
    <K, V> ConsumerRecord<K, V> parseRecord(Deserializers<K, V> deserializers,
                                            TopicPartition partition,
                                            Optional<Integer> leaderEpoch,
                                            TimestampType timestampType,
                                            Record record) {
        ByteBuffer keyBytes = record.key();
        ByteBuffer valueBytes = record.value();
        Headers headers = new RecordHeaders(record.headers());
        K key;
        V value;
        try {
            key = keyBytes == null ? null : deserializers.keyDeserializer().deserialize(partition.topic(), headers, keyBytes);
        } catch (RuntimeException e) {
            log.error("Key Deserializers with error: {}", deserializers);
            throw newRecordDeserializationException(DeserializationExceptionOrigin.KEY, partition, timestampType, record, e, headers);
        }
        try {
            value = valueBytes == null ? null : deserializers.valueDeserializer().deserialize(partition.topic(), headers, valueBytes);
        } catch (RuntimeException e) {
            log.error("Value Deserializers with error: {}", deserializers);
            throw newRecordDeserializationException(DeserializationExceptionOrigin.VALUE, partition, timestampType, record, e, headers);
        }
        return new ConsumerRecord<>(partition.topic(), partition.partition(), record.offset(),
                record.timestamp(), timestampType,
                keyBytes == null ? ConsumerRecord.NULL_SIZE : keyBytes.remaining(),
                valueBytes == null ? ConsumerRecord.NULL_SIZE : valueBytes.remaining(),
                key, value, headers, leaderEpoch);
    }

    private static RecordDeserializationException newRecordDeserializationException(DeserializationExceptionOrigin origin,
                                                                                    TopicPartition partition,
                                                                                    TimestampType timestampType,
                                                                                    Record record,
                                                                                    RuntimeException e,
                                                                                    Headers headers) {
        // copies, because the buffers of a reused Record change with the next record
        return new RecordDeserializationException(origin, partition, record.offset(), record.timestamp(), timestampType,
                copyOf(record.key()), copyOf(record.value()), headers,
                "Error deserializing " + origin.name() + " for partition " + partition + " at offset " + record.offset()
                        + ". If needed, please seek past the record to continue consumption.", e);
    }

    private static ByteBuffer copyOf(ByteBuffer buffer) {
        if (buffer == null)
            return null;
        ByteBuffer copy = ByteBuffer.allocate(buffer.remaining());
        copy.put(buffer.duplicate());
        copy.flip();
        return copy;
    }

    private Optional<Integer> maybeLeaderEpoch(int leaderEpoch) {
        return leaderEpoch == RecordBatch.NO_PARTITION_LEADER_EPOCH ? Optional.empty() : Optional.of(leaderEpoch);
    }

    private void consumeAbortedTransactionsUpTo(long offset) {
        if (abortedTransactions == null)
            return;

        while (!abortedTransactions.isEmpty() && abortedTransactions.peek().firstOffset() <= offset) {
            FetchResponseData.AbortedTransaction abortedTransaction = abortedTransactions.poll();
            abortedProducerIds.add(abortedTransaction.producerId());
        }
    }

    private boolean isBatchAborted(RecordBatch batch) {
        return batch.isTransactional() && abortedProducerIds.contains(batch.producerId());
    }

    private PriorityQueue<FetchResponseData.AbortedTransaction> abortedTransactions(FetchResponseData.PartitionData partition) {
        if (partition.abortedTransactions() == null || partition.abortedTransactions().isEmpty())
            return null;

        PriorityQueue<FetchResponseData.AbortedTransaction> abortedTransactions = new PriorityQueue<>(
                partition.abortedTransactions().size(), Comparator.comparingLong(FetchResponseData.AbortedTransaction::firstOffset)
        );
        abortedTransactions.addAll(partition.abortedTransactions());
        return abortedTransactions;
    }

    private boolean containsAbortMarker(RecordBatch batch) {
        if (!batch.isControlBatch())
            return false;

        try (var batchIterator = batch.streamingIterator(decompressionBufferSupplier)) {
            if (!batchIterator.hasNext())
                return false;

            Record firstRecord = batchIterator.next();
            return ControlRecordType.ABORT == ControlRecordType.parse(firstRecord.key());
        }
    }
}
