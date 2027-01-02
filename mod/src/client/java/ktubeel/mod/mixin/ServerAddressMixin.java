package ktubeel.mod.mixin;

import java.net.InetSocketAddress;

import net.minecraft.client.multiplayer.resolver.ServerAddress;

import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;

import ktubeel.mod.P2pEndpoint;

/**
 * Makes the virtual addresses usable by vanilla code.
 *
 * <p>Neither {@code p2p:secret} nor {@code udp:host:port} is a valid host:port
 * pair as far as Guava is concerned, so without this the server list ping would
 * fail with an invalid address and the edit screen would refuse to save.
 * Tunnel entries resolve to the loopback bridge when the tunnel is up, and to a
 * closed port otherwise (so the entry simply shows as offline). {@code tcp:}
 * entries resolve to the real target address; a recognised Ktubeel gateway is
 * pinged through the local bridge, any other server directly like a vanilla
 * client. Plain entries also kick the background TCP gateway probe here so a
 * server list ping has time to recognise a gateway before joining.</p>
 */
@Mixin(ServerAddress.class)
public class ServerAddressMixin {

    @Inject(method = "parseString", at = @At("HEAD"), cancellable = true)
    private static void mcP2p$parse(String address, CallbackInfoReturnable<ServerAddress> cir) {
        if (P2pEndpoint.isP2pAddress(address)) {
            // p2p:secret uses the public rendezvous; p2p:{host:port} uses
            // self-hosted signalling servers instead.
            int port = ktubeel.net.Addresses.isSignal(address)
                    ? P2pEndpoint.portForSignal(ktubeel.net.Addresses.signalSpecs(address))
                    : P2pEndpoint.portFor(P2pEndpoint.pskFrom(address));
            cir.setReturnValue(new ServerAddress("127.0.0.1", port));
            return;
        }
        if (P2pEndpoint.isTcpDirectAddress(address)) {
            // tcp:host:port — plain TCP to the explicit endpoint; only a
            // recognised Ktubeel gateway is routed through the local bridge.
            InetSocketAddress target = P2pEndpoint.tcpDirectTarget(address);
            cir.setReturnValue(target == null
                    ? new ServerAddress("127.0.0.1", ktubeel.net.Addresses.UNREACHABLE_PORT)
                    : routeTcp(target.getHostString(), target.getPort()));
            return;
        }
        if (P2pEndpoint.isTcpAddress(address)) {
            // Ask the rendezvous for the server IPv6; until it is known the
            // entry simply shows as offline.
            InetSocketAddress target = P2pEndpoint.tcpTarget(P2pEndpoint.tcpSecret(address));
            if (target != null) {
                cir.setReturnValue(routeTcp(target.getHostString(), target.getPort()));
            } else {
                cir.setReturnValue(new ServerAddress("127.0.0.1", ktubeel.net.Addresses.UNREACHABLE_PORT));
            }
            return;
        }
        // Plain host[:port]: leave the address untouched, but kick the gateway
        // probe now so a server list ping has time to identify a Ktubeel
        // gateway before the player hits join. Plain servers stay direct.
        String bare = ktubeel.net.Addresses.racyHost(address);
        if (bare != null) {
            InetSocketAddress target = ktubeel.net.Addresses.parseHostPort(bare);
            if (target != null) {
                P2pEndpoint.isKtubeelTcp(target.getHostString(), target.getPort());
            }
        }
        if (P2pEndpoint.isUdpAddress(address)) {
            InetSocketAddress target = P2pEndpoint.udpTarget(address);
            int port = target == null
                    ? ktubeel.net.Addresses.UNREACHABLE_PORT
                    : P2pEndpoint.directPort(target, P2pEndpoint.udpSecret(address));
            cir.setReturnValue(new ServerAddress("127.0.0.1", port));
        }
    }

    private static ServerAddress routeTcp(String host, int port) {
        int bridgePort = P2pEndpoint.ktubeelTcpPort(host, port);
        if (bridgePort == ktubeel.net.Addresses.UNREACHABLE_PORT) {
            return new ServerAddress(host, port);
        }
        return new ServerAddress("127.0.0.1", bridgePort);
    }

    @Inject(method = "isValidAddress", at = @At("HEAD"), cancellable = true)
    private static void mcP2p$valid(String address, CallbackInfoReturnable<Boolean> cir) {
        if (P2pEndpoint.isVirtualAddress(address)) {
            cir.setReturnValue(Boolean.TRUE);
        }
    }
}
