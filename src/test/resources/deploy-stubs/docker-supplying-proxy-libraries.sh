case "$1" in
  create) echo stub-container ;;
  cp) mkdir -p "$3" && cp -R "$PROXY_LIBRARIES/." "$3" ;;
  rm) ;;
  *) echo "unexpected docker $*" >&2; exit 2 ;;
esac
