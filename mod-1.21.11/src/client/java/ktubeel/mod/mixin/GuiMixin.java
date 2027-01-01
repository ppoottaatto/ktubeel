package ktubeel.mod.mixin;

import ktubeel.mod.KtubeelHud;

import net.minecraft.client.DeltaTracker;
import net.minecraft.client.gui.Gui;
import net.minecraft.client.gui.GuiGraphics;

import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;

/** Draws the traffic overlay after the vanilla HUD has been rendered. */
@Mixin(Gui.class)
public abstract class GuiMixin {

    @Inject(method = "render", at = @At("TAIL"))
    private void ktubeel$renderTrafficHud(GuiGraphics graphics, DeltaTracker delta, CallbackInfo ci) {
        KtubeelHud.render(graphics);
    }
}
