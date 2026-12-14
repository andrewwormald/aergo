import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.logbuffer.Header;
import io.aeron.samples.cluster.ClusterConfig;
import io.aeron.security.Authenticator;
import io.aeron.security.SessionProxy;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.ShutdownSignalBarrier;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

/**
 * Single-node cluster for the aergo live tests that requires a challenge /
 * response handshake. A client connecting with no credentials is challenged
 * with "nonce"; it is authenticated only if it answers "secret". The service
 * logs session open, message and close, which the tests read from stdout.
 */
public final class AuthClusterNode
{
    static final byte[] CHALLENGE = "nonce".getBytes(StandardCharsets.UTF_8);
    static final byte[] SECRET = "secret".getBytes(StandardCharsets.UTF_8);

    public static void main(final String[] args) throws Exception
    {
        final ClusterConfig config = ClusterConfig.create(
            0, Collections.singletonList("localhost"), 9998, new LoggingService());

        config.mediaDriverContext().dirDeleteOnStart(true);
        config.archiveContext().deleteArchiveOnStart(true);
        config.consensusModuleContext()
            .deleteDirOnStart(true)
            .ingressChannel("aeron:udp?endpoint=localhost:10000")
            .authenticatorSupplier(ChallengeAuthenticator::new);

        final ClusteredMediaDriver driver = ClusteredMediaDriver.launch(
            config.mediaDriverContext(), config.archiveContext(), config.consensusModuleContext());
        final ClusteredServiceContainer container = ClusteredServiceContainer.launch(
            config.clusteredServiceContext());

        System.out.println("aeron dir (media driver shared memory): " + driver.mediaDriver().context().aeronDirectoryName());
        new ShutdownSignalBarrier().await();
        CloseHelper.close(container);
        CloseHelper.close(driver);
    }

    static final class ChallengeAuthenticator implements Authenticator
    {
        private final java.util.Set<Long> preAuthenticated = new java.util.HashSet<>();

        public void onConnectRequest(final long sessionId, final byte[] credentials, final long nowMs)
        {
            System.out.println("auth connect request: session=" + sessionId + " credentials=" + credentials.length + " bytes");
            // Credentials given up front that match skip the challenge.
            if (Arrays.equals(SECRET, credentials))
            {
                preAuthenticated.add(sessionId);
            }
        }

        public void onChallengeResponse(final long sessionId, final byte[] credentials, final long nowMs)
        {
            System.out.println("auth challenge response: session=" + sessionId + " ok=" + Arrays.equals(SECRET, credentials));
            pendingOk.put(sessionId, Arrays.equals(SECRET, credentials));
        }

        private final java.util.Map<Long, Boolean> pendingOk = new java.util.HashMap<>();

        public void onConnectedSession(final SessionProxy proxy, final long nowMs)
        {
            if (preAuthenticated.remove(proxy.sessionId()))
            {
                System.out.println("auth accepted up front: session=" + proxy.sessionId());
                proxy.authenticate(new byte[0]);
                return;
            }
            proxy.challenge(CHALLENGE);
        }

        public void onChallengedSession(final SessionProxy proxy, final long nowMs)
        {
            final Boolean ok = pendingOk.remove(proxy.sessionId());
            if (null == ok)
            {
                return;
            }
            if (ok)
            {
                proxy.authenticate(new byte[0]);
            }
            else
            {
                proxy.reject();
            }
        }
    }

    static final class LoggingService implements ClusteredService
    {
        public void onStart(final Cluster cluster, final Image snapshotImage)
        {
            System.out.println("service started");
        }

        public void onSessionOpen(final ClientSession session, final long timestamp)
        {
            System.out.println("session open: id=" + session.id());
        }

        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason reason)
        {
            System.out.println("session close: id=" + session.id() + " reason=" + reason);
        }

        public void onSessionMessage(
            final ClientSession session, final long timestamp, final DirectBuffer buffer,
            final int offset, final int length, final Header header)
        {
            final byte[] b = new byte[length];
            buffer.getBytes(offset, b);
            System.out.println("session message: id=" + session.id() + " message=" + new String(b, StandardCharsets.UTF_8));
        }

        public void onTimerEvent(final long correlationId, final long timestamp) {}
        public void onTakeSnapshot(final ExclusivePublication publication) {}
        public void onRoleChange(final Cluster.Role newRole) { System.out.println("role change: " + newRole); }
        public void onTerminate(final Cluster cluster) {}
        public void onNewLeadershipTermEvent(
            final long leadershipTermId, final long logPosition, final long timestamp,
            final long termBaseLogPosition, final int leaderMemberId, final int logSessionId,
            final TimeUnit timeUnit, final int appVersion) {}
    }
}
