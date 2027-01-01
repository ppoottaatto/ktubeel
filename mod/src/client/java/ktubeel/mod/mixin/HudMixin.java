package ktubeel.mod.mixin;

import ktubeel.mod.KtubeelHud;

import net.minecraft.client.DeltaTracker;
import net.minecraft.client.gui.GuiGraphicsExtractor;
import net.minecraft.client.gui.Hud;

import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;

/** Draws the traffic overlay after the vanilla HUD has been extracted. */
@Mixin(Hud.class)
public abstract class HudMixin {

    @Inject(method = "extractRenderState", at = @At("TAIL"))
    private void ktubeel$renderTrafficHud(GuiGraphicsExtractor graphics, DeltaTracker delta, CallbackInfo ci) {
        KtubeelHud.render(graphics);
    }
}
