echo "kubectl $*" >> "$CALLS_LOG"
all="$*"
if [ -n "$FAILING_ARGUMENT" ]; then
  case "$all" in
    *"$FAILING_ARGUMENT"*) echo "stub: kubectl failed" >&2; exit 1 ;;
  esac
fi
case "$all" in
  *"exec -i deploy/kafka"*)
    while [ "$1" != "--" ]; do shift; done
    shift
    sed -e "s#/tmp/#$POD_TMP/#g" -e "s#/opt/kafka/bin#$KAFKA_BIN#" | "$@" ;;
  *) answer_a_cluster_query "$all" ;;
esac
