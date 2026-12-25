echo "$*" >> "$POD_TMP/producer-args.log"
inside_the_window="51 records sent, 50.0 records/sec (0.00 MB/sec), 3.10 ms avg latency, 7.00 ms max latency."
outside_the_window="100 records sent, 50.0 records/sec (0.00 MB/sec), 3.20 ms avg latency, 9.00 ms max latency."
total_of_all="1500 records sent, 49.8 records/sec (0.04 MB/sec), 3.15 ms avg latency, 585.00 ms max latency, 3 ms 50th, 4 ms 95th, 6 ms 99th, 8 ms 99.9th."
total_of_all_but_one="1499 records sent, 49.8 records/sec (0.04 MB/sec), 3.15 ms avg latency, 585.00 ms max latency, 3 ms 50th, 4 ms 95th, 6 ms 99th, 8 ms 99.9th."
case " $* " in
  *" --num-records 1500 "*)
    case "$PRODUCER_BEHAVIOUR" in
      load-reports-nothing) ;;
      load-reports-only-inside-the-window) echo "$inside_the_window" ;;
      load-reports-only-outside-the-window) sleep 1.5; echo "$outside_the_window" ;;
      load-fails-after-reporting)
        echo "$inside_the_window"
        echo "$outside_the_window"
        echo "ERROR: lost the connection to the proxy" >&2
        exit 1 ;;
      load-loses-a-record-but-exits-normally)
        echo "$inside_the_window"; sleep 1.5; echo "$outside_the_window"
        echo "java.util.concurrent.TimeoutException: Expiring 1 record(s)" >&2
        echo "$total_of_all_but_one" ;;
      produce-fails-while-the-load-runs)
        echo $$ > "$POD_TMP/load.pid"
        while :; do /bin/sleep 0.1; done ;;
      *) echo "$inside_the_window"; sleep 1.5; echo "$outside_the_window"; echo "$total_of_all" ;;
    esac ;;
  *)
    case "$PRODUCER_BEHAVIOUR" in
      produce-fails-while-the-load-runs)
        while [ ! -s "$POD_TMP/load.pid" ]; do /bin/sleep 0.05; done
        echo "ERROR: could not send the record" >&2; exit 1 ;;
      exits-with-an-error) echo "ERROR: could not send the record" >&2; exit 1 ;;
      reports-no-record) echo "Exception in the send callback" ;;
      *) echo "1 records sent, 7.5 records/sec (0.04 MB/sec), 133.00 ms avg latency, 133.00 ms max latency, 133 ms 50th." ;;
    esac ;;
esac
