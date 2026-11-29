(ns jepsen.turborel.certs
  "The suite's own certificate authority, and a certificate for each node,
  made with openssl on the control node as the test sets up.

  Replication requires mutual TLS (REPLICATION.TLS ON): each node presents
  SERVER.TLS_CERTIFICATE to the others, which verify it against REPLICATION.CA
  and the host REPLICATION.MEMBERS names for it. The same certificate serves
  clients (SERVER.TLS REQUIRED), whom it proves the node to. So each node's
  certificate names its host as a DNS subject alternative name and is good
  for both server and client authentication.

  Validity runs from 2020 to 2099, so no clock fault makes a certificate
  appear not yet valid or expired."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info]]))

(def start-date "20200101000000Z")
(def end-date   "20991231235959Z")

(defn- openssl!
  [dir & args]
  (let [{:keys [exit out err]} (apply shell/sh "openssl"
                                      (concat (map str args) [:dir (str dir)]))]
    (when-not (zero? exit)
      (throw (ex-info (str "openssl " (str/join " " args) " failed: " err)
                      {:exit exit, :out out, :err err})))
    out))

(defn- ca-config
  [dir]
  (str "[ ca ]\n"
       "default_ca = jepsen\n"
       "[ jepsen ]\n"
       "dir = " dir "\n"
       "database = $dir/index.txt\n"
       "new_certs_dir = $dir/issued\n"
       "serial = $dir/serial\n"
       "default_md = sha256\n"
       "policy = any_name\n"
       "unique_subject = no\n"
       "copy_extensions = none\n"
       "[ any_name ]\n"
       "commonName = supplied\n"
       "[ req ]\n"
       "distinguished_name = dn\n"
       "prompt = no\n"
       "[ dn ]\n"
       "CN = unused\n"))

(defn- key!
  [dir file]
  (openssl! dir "genpkey" "-algorithm" "EC"
            "-pkeyopt" "ec_paramgen_curve:P-256" "-out" file))

(defn- sign!
  "Signs csr into cert with the extensions of ext-text."
  [dir csr cert ext-text & extra]
  (let [ext (str cert ".ext")]
    (spit (io/file dir ext) ext-text)
    (apply openssl! dir "ca" "-batch" "-notext" "-config" "ca.cnf"
           "-startdate" start-date "-enddate" end-date
           "-in" csr "-out" cert "-extfile" ext
           extra)))

(defn node-cert-file [dir node] (str dir "/" node ".pem"))
(defn node-key-file  [dir node] (str dir "/" node ".key"))
(defn ca-file        [dir]      (str dir "/ca.pem"))

(defn generate!
  "Makes, in dir, ca.pem and a certificate and key for each node: <node>.pem
  and <node>.key. Does nothing if ca.pem is there already."
  [dir nodes]
  (let [d (io/file dir)]
    (when-not (.exists (io/file d "ca.pem"))
      (info "Generating the certificate authority and node certificates in" dir)
      (.mkdirs (io/file d "issued"))
      (spit (io/file d "index.txt") "")
      (spit (io/file d "serial") "1000\n")
      (spit (io/file d "ca.cnf") (ca-config (.getCanonicalPath d)))
      (key! d "ca.key")
      (openssl! d "req" "-new" "-key" "ca.key" "-config" "ca.cnf"
                "-subj" "/CN=Turborel Jepsen CA" "-out" "ca.csr")
      (sign! d "ca.csr" "ca.pem"
             (str "basicConstraints = critical, CA:TRUE\n"
                  "keyUsage = critical, keyCertSign, cRLSign\n"
                  "subjectKeyIdentifier = hash\n")
             "-selfsign" "-keyfile" "ca.key")
      (doseq [node nodes]
        (key! d (str node ".key"))
        (openssl! d "req" "-new" "-key" (str node ".key") "-config" "ca.cnf"
                  "-subj" (str "/CN=" node) "-out" (str node ".csr"))
        (sign! d (str node ".csr") (str node ".pem")
               (str "basicConstraints = critical, CA:FALSE\n"
                    "keyUsage = critical, digitalSignature\n"
                    "extendedKeyUsage = serverAuth, clientAuth\n"
                    "subjectAltName = DNS:" node "\n"
                    "authorityKeyIdentifier = keyid\n"
                    "subjectKeyIdentifier = hash\n")
               "-cert" "ca.pem" "-keyfile" "ca.key"))))
  dir)
