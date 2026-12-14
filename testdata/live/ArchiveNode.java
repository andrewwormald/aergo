import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.archive.codecs.SourceLocation;

import java.io.File;

/**
 * An Aeron media driver with an archive that records the given aeron:ipc
 * streams, for the live tests of the catch-up. Prints READY when it is up, and
 * runs until its stdin closes.
 *
 * args: aeronDir archiveDir controlPort stream...
 */
public class ArchiveNode
{
    public static void main(final String[] args) throws Exception
    {
        final String aeronDir = args[0];
        final File archiveDir = new File(args[1]);
        final String control = "aeron:udp?endpoint=127.0.0.1:" + args[2];

        final MediaDriver.Context driverCtx = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true);
        final Archive.Context archiveCtx = new Archive.Context()
            .aeronDirectoryName(aeronDir)
            .archiveDir(archiveDir)
            .controlChannel(control)
            .replicationChannel("aeron:udp?endpoint=127.0.0.1:0")
            .threadingMode(ArchiveThreadingMode.SHARED)
            .deleteArchiveOnStart(true);

        try (ArchivingMediaDriver ignored = ArchivingMediaDriver.launch(driverCtx, archiveCtx);
            Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir));
            AeronArchive archive = AeronArchive.connect(new AeronArchive.Context()
                .aeron(aeron)
                .controlRequestChannel(control)
                .controlResponseChannel("aeron:udp?endpoint=127.0.0.1:0")))
        {
            for (int i = 3; i < args.length; i++)
            {
                archive.startRecording("aeron:ipc", Integer.parseInt(args[i]), SourceLocation.LOCAL);
            }
            System.out.println("READY");
            System.out.flush();
            while (System.in.read() >= 0)
            {
            }
        }
    }
}
