for i in $(seq 10); do
  echo "metrics|grep 'FATAL_CORE_DUMP_CORRUPT_BUFFER_9999'" | ./bins/client
  echo "metrics|grep 'DATABASE_TRANSACTION_TIMEOUT_WARN'" | ./bins/client
  echo "metrics|grep 'HTTP_REQUEST_GET_INDEX_SUCCESS_200'" | ./bins/client
done
