emit() {
  if [ "$3" -eq 0 ]; then
    head -c "$1" /dev/zero | tr '\0' "$2"
  else
    head -c $(($3 - 1)) /dev/zero | tr '\0' "$2"
    printf '\0'
    head -c $(($1 - $3)) /dev/zero | tr '\0' "$2"
  fi
  echo
}
case " $* " in
  *" claim-check-proxy:9192 "*)
    emit "${LENGTH_OF_RECORD_1:-1024}" b "${NUL_IN_RECORD_1:-0}"
    emit 1025 c "${NUL_IN_RECORD_2:-0}"
    emit 5000 a "${NUL_IN_RECORD_3:-0}" ;;
  *)
    emit 1024 b "${NUL_IN_BROKER_VALUE:-0}"
    echo "KRC1 stand-in envelope one"
    echo "KRC1 stand-in envelope two" ;;
esac
