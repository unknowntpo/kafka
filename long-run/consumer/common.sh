# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# common.sh full|trial [sections]: installs a JDK and starts bench.py, or the file in SCRIPT
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
export DEBIAN_FRONTEND=noninteractive
sudo apt-get -o DPkg::Lock::Timeout=300 update -q
sudo apt-get -o DPkg::Lock::Timeout=300 install -y -q openjdk-21-jdk-headless git python3 curl
JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(ls -d /usr/lib/jvm/java-21-openjdk-*/bin/javac | head -1)")")")
export JAVA_HOME PATH=$JAVA_HOME/bin:$PATH
# Maven Central limits the number of downloads, so its mirror comes first.
mkdir -p ~/.gradle/init.d
cat > ~/.gradle/init.d/mirror.gradle <<'G'
def mirror = 'https://maven-central.storage-download.googleapis.com/maven2'
beforeSettings { s -> s.pluginManagement.repositories { maven { url = mirror }; gradlePluginPortal() } }
beforeProject { p ->
  p.buildscript.repositories { maven { url = mirror } }
  p.repositories { maven { url = mirror } }
}
G
exec python3 -u "$here/${SCRIPT:-bench.py}" "$@"
