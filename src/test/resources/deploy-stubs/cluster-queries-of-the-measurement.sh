answer_a_cluster_query() {
  all=$1
  case "$all" in
    *"spec.replicas"*) echo "${PROXY_REPLICAS:-1}" ;;
    *"get deployment"*) echo 1 ;;
    *"get pods"*) echo pod/claim-check-proxy-abc ;;
    *" logs "*) echo "2026-12-22T10:00:00Z Created AWS clients for region=eu-west-1" ;;
  esac
}
