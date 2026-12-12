SOURCE: https://theaeronfiles.com/aeron-cluster/tools/

# Cluster Tools

 todo: work in progress

Cluster tools page:

- does it help to show the files that the tools are working on, on the overview diagram?

ClusterTool is the only thing that uses ClusterControlAdapter.

ClusterControlAdapter is given:

- a Subscription to controlChannel and serviceStreamId

- a Listener that it can call, when receiving messages from the Subscription:

- ClusterMembersResponse

- ClusterMembersExtendedResponse

The Subscription took controlChannel and serviceStreamId from the MarkFileHeader within ClusterMarkFile.
