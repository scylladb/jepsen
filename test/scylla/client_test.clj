(ns scylla.client-test
  (:require [clojure.test :refer [deftest is]]
            [scylla.client :as c]))

(deftest keyspace-opts-test
  ; Tablets are switched off only on a cluster we did not install: a release
  ; we install ourselves may be too old to know the option.
  (is (= {:enabled false} (:tablets (c/keyspace-opts {:install-scylla false}))))
  (is (not (contains? (c/keyspace-opts {:install-scylla true}) :tablets)))
  (is (= :SimpleStrategy (get-in (c/keyspace-opts {}) [:replication :class]))))
