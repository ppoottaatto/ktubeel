package ktubeel.mod.mixin;

import com.mojang.blaze3d.platform.InputConstants;

import ktubeel.mod.KtubeelHud;

import net.minecraft.client.KeyboardHandler;
import net.minecraft.client.Minecraft;
import net.minecraft.client.input.KeyEvent;

import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;

/** Adds the F3+K overlay toggle next to the vanilla debug key combinations. */
@Mixin(KeyboardHandler.class)
public abstract class KeyboardHandlerMixin {

    @Inject(method = "keyPress", at = @At("HEAD"), cancellable = true)
    private void ktubeel$hudKey(long window, int action, KeyEvent event, CallbackInfo ci) {
        if (action != InputConstants.PRESS) {
            return;
        }
        Minecraft minecraft = Minecraft.getInstance();
        if (minecraft.screen != null) {
            return;
        }
        if (!InputConstants.isKeyDown(minecraft.getWindow(), InputConstants.KEY_F3)) {
            return;
        }
        if (InputConstants.getKey(event).getValue() != InputConstants.KEY_K) {
            return;
        }
        KtubeelHud.toggle();
        ci.cancel();
    }
}
