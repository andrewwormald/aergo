import io.aeron.cluster.codecs.*;
import org.agrona.ExpandableArrayBuffer;

public final class Golden {
    static String hex(ExpandableArrayBuffer b, int len) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < len; i++) sb.append(String.format("%02x", b.getByte(i)));
        return sb.toString();
    }
    public static void main(String[] a) {
        ExpandableArrayBuffer b = new ExpandableArrayBuffer(512);
        MessageHeaderEncoder h = new MessageHeaderEncoder();
        int n;
        SessionCloseRequestEncoder c = new SessionCloseRequestEncoder();
        c.wrapAndApplyHeader(b, 0, h).leadershipTermId(0x1122334455667788L).clusterSessionId(0x0102030405060708L);
        n = MessageHeaderEncoder.ENCODED_LENGTH + c.encodedLength();
        System.out.println("SessionCloseRequest " + hex(b, n));
        NewLeaderEventEncoder e = new NewLeaderEventEncoder();
        e.wrapAndApplyHeader(b, 0, h).leadershipTermId(0x1122334455667788L).clusterSessionId(0x0102030405060708L)
            .leaderMemberId(2).ingressEndpoints("0=h0:1,1=h1:2");
        n = MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        System.out.println("NewLeaderEvent " + hex(b, n));
        ChallengeEncoder ch = new ChallengeEncoder();
        ch.wrapAndApplyHeader(b, 0, h).correlationId(0x1122334455667788L).clusterSessionId(0x0102030405060708L)
            .putEncodedChallenge(new byte[]{9,8,7}, 0, 3);
        n = MessageHeaderEncoder.ENCODED_LENGTH + ch.encodedLength();
        System.out.println("Challenge " + hex(b, n));
        SessionEventEncoder s = new SessionEventEncoder();
        s.wrapAndApplyHeader(b, 0, h).clusterSessionId(0x0102030405060708L).correlationId(0x1122334455667788L)
            .leadershipTermId(5).leaderMemberId(1).code(EventCode.OK).version(0x000300).detail("d");
        n = MessageHeaderEncoder.ENCODED_LENGTH + s.encodedLength();
        System.out.println("SessionEvent " + hex(b, n));
        System.out.println("schemaVersion " + MessageHeaderEncoder.SCHEMA_VERSION + " sessionEventBlock " + SessionEventEncoder.BLOCK_LENGTH);
    }
}
