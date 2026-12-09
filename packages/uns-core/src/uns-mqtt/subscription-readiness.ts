export type MqttQos = 0 | 1 | 2;
export type MqttSubscriptionStatus = {
  filter: string;
  requestedQos: MqttQos;
  grantedQos: MqttQos | null;
  reasonCode: number | null;
};

/** Correlates actual wire requests and acknowledgements, including batched filters. */
export class SubscriptionReadiness {
  private connected = false;
  private sequence = 0;
  private revision = 0;

  get snapshotRevision(): number { return this.revision; }
  private filters = new Map<string, {revision: number; acknowledged: boolean} & MqttSubscriptionStatus>();
  private pending = new Map<number, {remove: boolean; filters: Array<{topic: string; revision: number}>}>();

  connection(connected: boolean): void {
    this.connected = connected;
    if (!connected && (this.filters.size || this.pending.size)) {
      this.filters.clear();
      this.pending.clear();
      this.revision++;
    }
  }

  sent(packet: {cmd: string; messageId?: number; subscriptions?: Array<{topic: string; qos?: MqttQos}>; unsubscriptions?: string[]}): void {
    if (!['subscribe', 'unsubscribe'].includes(packet.cmd) || !Number.isInteger(packet.messageId)) return;
    const topics: Array<{topic: string; qos?: MqttQos}> | undefined = packet.cmd === 'subscribe' ? packet.subscriptions : packet.unsubscriptions?.map(topic => ({topic}));
    if (!topics?.length) return;
    const filters = topics.map(({topic, qos}) => {
      const revision = ++this.sequence;
      const previous = this.filters.get(topic);
      this.filters.set(topic, {
        filter: topic, revision, acknowledged: false,
        requestedQos: qos ?? previous?.requestedQos ?? 0,
        grantedQos: null, reasonCode: null,
      });
      return {topic, revision};
    });
    this.revision++;
    this.pending.set(packet.messageId!, {remove: packet.cmd === 'unsubscribe', filters});
  }

  received(packet: {cmd: string; messageId?: number; granted?: unknown[]}): void {
    if (!['suback', 'unsuback'].includes(packet.cmd) || packet.messageId === undefined) return;
    const pending = this.pending.get(packet.messageId);
    if (!pending || pending.remove !== (packet.cmd === 'unsuback')) return;
    this.pending.delete(packet.messageId);
    this.revision++;
    pending.filters.forEach(({topic, revision}, index) => {
      const filter = this.filters.get(topic);
      if (!filter || filter.revision !== revision) return;
      const grant = packet.granted?.[index];
      const accepted = pending.remove ? grant === undefined || grant === 0 || grant === 17 : grant === 0 || grant === 1 || grant === 2;
      if (pending.remove && accepted) this.filters.delete(topic);
      else this.filters.set(topic, {
        ...filter, acknowledged: accepted && !pending.remove,
        grantedQos: !pending.remove && (grant === 0 || grant === 1 || grant === 2) ? grant : null,
        reasonCode: typeof grant === "number" ? grant : null,
      });
    });
  }

  snapshot(): MqttSubscriptionStatus[] {
    return [...this.filters.values()].map(({filter, requestedQos, grantedQos, reasonCode}) => ({
      filter, requestedQos, grantedQos, reasonCode,
    }));
  }

  ready(): boolean {
    return this.filters.size > 0 && this.handoverReady();
  }

  /** A connected output-only proxy has an empty input boundary, not a pending SUBACK. */
  handoverReady(): boolean {
    return this.connected && this.pending.size === 0
      && [...this.filters.values()].every(filter => filter.acknowledged);
  }
}
