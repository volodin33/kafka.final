# kafka-topics --describe uses whitespace between fields and commas between configs.
BEGIN { FS = "[[:space:],]+" }
$1 == "Topic:" && $2 == name {
    partitions = replicas = minimum = 0
    for (i = 3; i <= NF; i++) {
        if ($i == "PartitionCount:") partitions = ($(i+1) == parts)
        if ($i == "ReplicationFactor:") replicas = ($(i+1) == rf)
        if ($i == "min.insync.replicas=" isr) minimum = 1
    }
    if (partitions && replicas && minimum) { found = 1; exit }
}
END { exit !found }
