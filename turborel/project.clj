(defproject jepsen.turborel "0.1.0-SNAPSHOT"
  :description "Jepsen tests for Turborel, a relational database system"
  :url "https://github.com/turborel/jepsen/tree/main/turborel"
  :license {:name "Eclipse Public License"
            :url  "http://www.eclipse.org/legal/epl-v10.html"}
  ; jepsen 0.3.15 is the last release the fork's jepsen/ directory is built
  ; on. turborel-jdbc is not published: CI builds it from turborel-java and
  ; installs it in the local Maven repository (see README.md).
  :dependencies [[org.clojure/clojure "1.12.6"]
                 [jepsen "0.3.15"]
                 [com.turborel/turborel-jdbc "0.0.0"]]
  :main jepsen.turborel
  :jvm-opts ["-Xmx6g"
             "-Djava.awt.headless=true"
             "-server"
             "-XX:-OmitStackTraceInFastThrow"
             ; The readdress fault moves a node to a new address: names
             ; are resolved afresh each time.
             "-Dsun.net.inetaddr.ttl=0"]
  :test-selectors {:default (fn [m] (not (:integration m)))}
  :repl-options {:init-ns jepsen.turborel})
