answer_a_cluster_query() {
  all=$1
  case "$all" in
    *awslocal*)
      rest=${all#*claim-checks/}
      topic=${rest%%/*}
      echo "2026-12-22 10:00:00       1025 claim-checks/$topic/aaa"
      echo "2026-12-22 10:00:00       5000 claim-checks/$topic/bbb" ;;
    *"env TOPIC="*)
      topic=${all#*TOPIC=}
      topic=${topic%% *}
      echo "1025 claim-checks/$topic/aaa"
      echo "5000 claim-checks/$topic/bbb" ;;
  esac
}
