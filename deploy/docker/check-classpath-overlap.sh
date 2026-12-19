#!/bin/sh
set -eu

image=${1:?usage: check-classpath-overlap.sh IMAGE [PLUGIN_DIRECTORY]}
plugin_directory=${2:-build/plugin/claim-check}
proxy_libraries=/opt/kroxylicious/libs

work_directory=$(mktemp -d)
container=$(docker create "$image")

cleanup() {
    docker rm "$container" >/dev/null
    rm -rf "$work_directory"
}
trap cleanup EXIT

list_classes() {
    for jar in "$1"/*.jar; do
        unzip -Z1 "$jar" | awk -v jar="$(basename "$jar")" \
            '/\.class$/ && !/^META-INF\// && $0 != "module-info.class" { print $0 "\t" jar }'
    done
}

docker cp "$container:$proxy_libraries/." "$work_directory/libs" >/dev/null
list_classes "$plugin_directory" | sort >"$work_directory/plugin-classes.tsv"
list_classes "$work_directory/libs" | sort >"$work_directory/proxy-classes.tsv"

join -t "$(printf '\t')" -j 1 "$work_directory/plugin-classes.tsv" "$work_directory/proxy-classes.tsv" |
    awk -F '\t' '$2 != $3 { duplicates[$2 " shadows or is shadowed by " $3]++ }
        END {
            for (pair in duplicates) {
                print duplicates[pair] " classes: " pair
            }
            exit (length(duplicates) > 0)
        }' ||
    {
        echo "The plugin directory repeats classes that $image already supplies under $proxy_libraries" >&2
        exit 1
    }

echo "No class in $plugin_directory is also supplied by a different JAR in $image"
