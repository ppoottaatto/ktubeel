package ktubeel.mod.mixin;

import java.net.InetSocketAddress;

import net.minecraft.client.Minecraft;
import net.minecraft.client.gui.screens.ConnectScreen;
import net.minecraft.client.gui.screens.DisconnectedScreen;
import net.minecraft.client.gui.screens.Screen;
import net.minecraft.client.multiplayer.ServerData;
import net.minecraft.client.multiplayer.TransferState;
import net.minecraft.client.multiplayer.resolver.ServerAddress;
import net.minecraft.network.chat.Component;

import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.Shadow;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.Redirect;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;

import ktubeel.mod.P2pEndpoint;
import ktubeel.net.Addresses;

/**
 * Replaces the actual socket connect of the vanilla connecting screen.
 *
 * <p>The whole vanilla flow (screen, cancel button, quick play bookkeeping,
 * report environment) already happened by the time {@code connect} is called;
 * only the address the connection is made to is changed to the local bridge.
 * Failures use vanilla's own screen and wording.</p>
 *
 * <p>Tunnel entries use the local loopback bridge, and TCP entries use it only
 * when a background probe has recognised the peer as a Ktubeel gateway (so it
 * still gets the record layer); a plain Minecraft server always gets the real
 * address and is connected directly, with no bridge and no extra round trip.
 * Plain {@code host[:port]} addresses race two paths: a direct UDP tunnel
 * starts at once and vanilla TCP 50 ms later, whichever answers first wins.
 * Singleplayer (the integrated server) is left alone.</p>
 *
 * <p>For a p2p, udp or tcp entry the title of that screen also names the
 * path that was chosen, for example {@code 正在连接至服务器… (UDP)}. Only the
 * title is annotated, and plain {@code tcp:host:port} adds nothing.</p>
 */
@Mixin(ConnectScreen.class)
public class ConnectScreenMixin {

    @Shadow
    private Component status;

    @Inject(method = "updateStatus", at = @At("HEAD"), cancellable = true)
    private void mcP2p$annotateStatus(Component message, CallbackInfo callback) {
        String label = P2pEndpoint.connectingLabel(this);
        if (label == null || message == null) {
            return;
        }
        this.status = message.copy().append(" (" + label + ")");
        callback.cancel();
    }

    @Redirect(
            method = "startConnecting",
            at = @At(
                    value = "INVOKE",
                    target = "Lnet/minecraft/client/gui/screens/ConnectScreen;connect("
                            + "Lnet/minecraft/client/Minecraft;"
                            + "Lnet/minecraft/client/multiplayer/resolver/ServerAddress;"
                            + "Lnet/minecraft/client/multiplayer/ServerData;"
                            + "Lnet/minecraft/client/multiplayer/TransferState;)V"))
    private static void mcP2p$connect(ConnectScreen screen, Minecraft minecraft, ServerAddress address,
                                      ServerData serverData, TransferState transferState) {
        // The entry's address carries the configuration, so prefer it over the
        // (already rewritten) resolved address.
        String raw = serverData != null && serverData.ip != null && !serverData.ip.isBlank()
                ? serverData.ip
                : address.getHost();

        ConnectScreenAccess access = (ConnectScreenAccess) screen;

        if (P2pEndpoint.isTcpDirectAddress(raw)) {
            // tcp:host:port — explicit TCP endpoint, no rendezvous and no
            // label; a recognised Ktubeel gateway is bridged, plain servers
            // are connected directly
            InetSocketAddress target = P2pEndpoint.tcpDirectTarget(raw);
            if (target == null) {
                failLikeVanilla(access, minecraft, new java.io.IOException("invalid address"));
                return;
            }
            access.mcP2p$invokeConnect(minecraft, routeTcp(target.getHostString(), target.getPort()),
                    serverData, transferState);
            return;
        }
        if (P2pEndpoint.isTcpAddress(raw)) {
            connectTcp(screen, access, minecraft, raw, serverData, transferState);
            return;
        }
        if (P2pEndpoint.isUdpAddress(raw)) {
            connectDirect(screen, access, minecraft, raw, serverData, transferState);
            return;
        }
        if (P2pEndpoint.isP2pAddress(raw) || P2pEndpoint.isP2pHost(address.getHost())) {
            connectRendezvous(screen, access, minecraft, raw, serverData, transferState);
            return;
        }
        if (minecraft.getSingleplayerServer() == null && P2pEndpoint.isRacyAddress(raw)) {
            connectRace(screen, access, minecraft, raw, serverData, transferState);
            return;
        }
        access.mcP2p$invokeConnect(minecraft, address, serverData, transferState);
    }

    /**
     * A plain {@code host[:port]} entry: the UDP tunnel is started at once and
     * TCP 50 ms later, and whichever answers first is used. The TCP path is
     * direct for plain servers and goes through the local bridge only for a
     * recognised Ktubeel gateway. The status line names the winner in parentheses.
     */
    private static void connectRace(ConnectScreen screen, ConnectScreenAccess access, Minecraft minecraft,
                                    String raw, ServerData serverData, TransferState transferState) {
        String target = Addresses.racyHost(raw);
        if (target == null) {
            access.mcP2p$invokeConnect(minecraft, new ServerAddress(raw, 25565), serverData, transferState);
            return;
        }
        P2pEndpoint.race(target, null).whenComplete((choice, error) -> minecraft.execute(() -> {
            if (minecraft.gui.screen() != screen) {
                return;
            }
            if (error != null || choice == null) {
                failLikeVanilla(access, minecraft, unwrap(error));
                return;
            }
            P2pEndpoint.setConnectingLabel(screen, choice.path());
            access.mcP2p$invokeConnect(minecraft,
                    new ServerAddress(choice.address().getHostString(), choice.address().getPort()),
                    serverData, transferState);
        }));
    }

    private static void connectRendezvous(ConnectScreen screen, ConnectScreenAccess access, Minecraft minecraft,
                                          String raw, ServerData serverData, TransferState transferState) {
        String psk = P2pEndpoint.pskFrom(raw);
        if (psk.isEmpty()) {
            failLikeVanilla(access, minecraft,
                    new java.io.IOException("no p2p secret configured"));
            return;
        }
        var opening = Addresses.isSignal(raw)
                ? P2pEndpoint.establishSelf(Addresses.signalSpecs(raw))
                : P2pEndpoint.establish(psk);
        opening.whenComplete((bridge, error) -> minecraft.execute(() -> {
            if (minecraft.gui.screen() != screen) {
                return; // cancelled while punching
            }
            if (error != null || bridge == null) {
                failLikeVanilla(access, minecraft, unwrap(error));
                return;
            }
            // Name the path that was chosen in the connecting screen title.
            P2pEndpoint.setConnectingLabel(screen, bridge.pathLabel());
            access.mcP2p$invokeConnect(minecraft,
                    new ServerAddress("127.0.0.1", bridge.port()), serverData, transferState);
        }));
    }

    /**
     * {@code tcp:<secret>}: ask the rendezvous for the server's public IPv6;
     * a recognised Ktubeel gateway is bridged for the record layer, any other
     * server gets that real address directly.
     */
    private static void connectTcp(ConnectScreen screen, ConnectScreenAccess access, Minecraft minecraft,
                                   String raw, ServerData serverData, TransferState transferState) {
        String secret = P2pEndpoint.tcpSecret(raw);
        P2pEndpoint.resolveTcp(secret).whenComplete((target, error) -> minecraft.execute(() -> {
            if (minecraft.gui.screen() != screen) {
                return;
            }
            if (error != null || target == null) {
                failLikeVanilla(access, minecraft, unwrap(error));
                return;
            }
            P2pEndpoint.setConnectingLabel(screen, "IPv6 Direct");
            access.mcP2p$invokeConnect(minecraft, routeTcp(target.getHostString(), target.getPort()),
                    serverData, transferState);
        }));
    }

    /**
     * A recognised Ktubeel TCP gateway goes through the local bridge so the
     * record layer still applies; any other server is connected directly.
     */
    private static ServerAddress routeTcp(String host, int port) {
        int bridgePort = P2pEndpoint.ktubeelTcpPort(host, port);
        if (bridgePort == Addresses.UNREACHABLE_PORT) {
            return new ServerAddress(host, port);
        }
        return new ServerAddress("127.0.0.1", bridgePort);
    }

    private static void connectDirect(ConnectScreen screen, ConnectScreenAccess access, Minecraft minecraft,
                                      String raw, ServerData serverData, TransferState transferState) {
        InetSocketAddress target = P2pEndpoint.udpTarget(raw);
        if (target == null) {
            failLikeVanilla(access, minecraft, new IllegalArgumentException("Invalid address"));
            return;
        }
        String secret = P2pEndpoint.udpSecret(raw);
        P2pEndpoint.establishDirect(target, secret).whenComplete((bridge, error) -> minecraft.execute(() -> {
            if (minecraft.gui.screen() != screen) {
                return;
            }
            if (error != null || bridge == null) {
                // Same screen vanilla shows for a failed connection, with the
                // same reason format, so a direct connection fails exactly like
                // any other unreachable server.
                failLikeVanilla(access, minecraft, unwrap(error));
                return;
            }
            access.mcP2p$invokeConnect(minecraft,
                    new ServerAddress("127.0.0.1", bridge.port()), serverData, transferState);
        }));
    }

    /** Vanilla's own failure presentation: connectFailedTitle + generic reason. */
    private static void failLikeVanilla(ConnectScreenAccess access, Minecraft minecraft, Throwable error) {
        Screen parent = access.mcP2p$parent();
        String detail = error == null || error.getMessage() == null ? "unknown" : error.getMessage();
        P2pEndpoint.LOG.warn("[ktubeel] connection failed: {}", detail);
        minecraft.gui.setScreen(new DisconnectedScreen(
                parent,
                access.mcP2p$connectFailedTitle(),
                Component.translatable("disconnect.genericReason", detail)));
    }

    private static Throwable unwrap(Throwable error) {
        if (error instanceof java.util.concurrent.CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        return error;
    }
}
