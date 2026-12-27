# Đọc Cassandra/Redis bằng tài khoản có sẵn trong Secret (được source, không chạy trực tiếp).
# Mật khẩu đi qua stdin vào file tạm trong pod, không nằm trên dòng lệnh và không in ra.
CQL_POD=${CQL_POD:-cassandra-2}
secret_() { kubectl -n storage get secret shoppulse-secrets -o jsonpath="{.data.$1}" | base64 -d; }
cql_login() {
  printf '[authentication]\nusername = %s\npassword = %s\n' "$(secret_ CASSANDRA_READER_USER)" "$(secret_ CASSANDRA_READER_PASSWORD)" \
    | kubectl -n storage exec -i "$CQL_POD" -c cassandra -- bash -c 'umask 077; cat > /tmp/reader.rc'
}
cql_logout() { kubectl -n storage exec "$CQL_POD" -c cassandra -- rm -f /tmp/reader.rc >/dev/null 2>&1 || true; }
cql() { kubectl -n storage exec "$CQL_POD" -c cassandra -- cqlsh --cqlshrc=/tmp/reader.rc --request-timeout=60 -e "PAGING OFF; $1" 2>/dev/null; }
redis_() { kubectl -n storage exec deploy/redis -- sh -c 'REDISCLI_AUTH=$REDIS_PASSWORD redis-cli "$@"' sh "$@"; }
hdfs_() { kubectl -n storage exec hdfs-namenode-0 -- env HADOOP_USER_NAME=spark hdfs dfs "$@" 2> >(grep -v log4j >&2); }
