import { Component, computed, signal } from "@angular/core";
import type { Channel } from "eventradio";
import { injectStatus, injectValue } from "eventradio/angular";

@Component({
  selector: "live-price",
  standalone: true,
  inputs: [{ name: "quote", required: true }],
  template: `
    <strong>{{ value()?.toFixed(2) ?? "..." }}</strong>
    <span [attr.data-state]="status()?.freshness">
      {{ status()?.freshness }}
    </span>
  `,
})
export class Price {
  private readonly channel = signal<Channel<number> | undefined>(undefined);
  readonly value = injectValue(this.channel);
  readonly status = injectStatus(computed(() => this.channel()?.status));

  set quote(channel: Channel<number>) {
    this.channel.set(channel);
  }
}
