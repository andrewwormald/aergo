# Cluster golden bytes

`Golden.java` encodes the cluster client-facing messages with Aeron's own
generated codecs (`io.aeron.cluster.codecs`, schema 111 v12, Aeron 1.47.0).
Its output is pasted into `cluster_golden_test.go`, so the Go codecs are
checked against bytes a real cluster produces and reads, not against
themselves.

Regenerate (JDK 21; JDK 25 fails inside Agrona 1.47):

    curl -O https://repo1.maven.org/maven2/io/aeron/aeron-all/1.47.0/aeron-all-1.47.0.jar
    javac -cp aeron-all-1.47.0.jar Golden.java
    java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp aeron-all-1.47.0.jar:. Golden
