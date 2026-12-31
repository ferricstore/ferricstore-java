package com.ferricstore;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

final class ClusterNodeTestSupport {
    private ClusterNodeTestSupport() {}

    static String loopbackHost() {
        return InetAddress.getLoopbackAddress().getHostAddress();
    }

    static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    static int[] freeThreePorts() throws IOException {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket a = new ServerSocket(0, 50, loopback);
                ServerSocket b = new ServerSocket(0, 50, loopback);
                ServerSocket c = new ServerSocket(0, 50, loopback)) {
            return new int[] {a.getLocalPort(), b.getLocalPort(), c.getLocalPort()};
        }
    }

    static String clusterNodesArg(String host, int[] nativePorts, int[] peerPorts) {
        StringBuilder nodes = new StringBuilder();
        for (int index = 0; index < nativePorts.length; index++) {
            if (index > 0) {
                nodes.append(',');
            }
            nodes.append(host)
                    .append(':')
                    .append(nativePorts[index])
                    .append(':')
                    .append(peerPorts[index]);
        }
        return nodes.toString();
    }

    static Process startStaticNode(
            String binary,
            Path nodeDir,
            String host,
            int nativePort,
            int peerPort,
            String clusterNodes,
            int nodeId)
            throws IOException {
        Files.createDirectories(nodeDir);
        return new ProcessBuilder(
                        binary,
                        "--data-dir",
                        nodeDir.toString(),
                        "--host",
                        host,
                        "--port",
                        Integer.toString(nativePort),
                        "--peer-port",
                        Integer.toString(peerPort),
                        "--shards",
                        "4",
                        "--discovery",
                        "static",
                        "--cluster-nodes",
                        clusterNodes,
                        "--node-id",
                        Integer.toString(nodeId))
                .redirectErrorStream(true)
                .start();
    }

    static void destroyAll(List<Process> processes) throws InterruptedException {
        for (Process proc : processes) {
            proc.destroyForcibly();
            proc.waitFor(5, TimeUnit.SECONDS);
        }
    }
}
