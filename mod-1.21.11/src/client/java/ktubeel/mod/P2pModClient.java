package ktubeel.mod;

import net.fabricmc.api.ClientModInitializer;

/** Entry point; all the work happens in the mixins and the server entries. */
public class P2pModClient implements ClientModInitializer {

    @Override
    public void onInitializeClient() {
        // Only the resource name is logged, never an address: entries may carry
        // a shared secret.
        P2pEndpoint.LOG.info("[ktubeel] ready; server entries come from {}", P2pEndpoint.CONFIG_RESOURCE);
    }
}
