import {describe,it,expect} from 'vitest';
import {SubscriptionReadiness} from '../packages/uns-core/src/uns-mqtt/subscription-readiness';
const subscribe=(s:SubscriptionReadiness,id=1,topics=['a/#','b/#'])=>s.sent({cmd:'subscribe',messageId:id,subscriptions:topics.map(topic=>({topic}))});
describe('broker-acknowledged subscription readiness',()=>{
 it('never treats connect, sent SUBSCRIBE, partial or rejected grants as ready',()=>{const s=new SubscriptionReadiness();s.connection(true);expect(s.ready()).toBe(false);subscribe(s);expect(s.ready()).toBe(false);s.received({cmd:'suback',messageId:1,granted:[0,128]});expect(s.ready()).toBe(false);subscribe(s,2);s.received({cmd:'suback',messageId:2,granted:[0,1]});expect(s.ready()).toBe(true)});
 it('requires matching ACKs, not unrelated packets',()=>{const s=new SubscriptionReadiness();s.connection(true);subscribe(s);s.received({cmd:'suback',messageId:2,granted:[0,0]});expect(s.ready()).toBe(false);s.received({cmd:'suback',messageId:1,granted:[0]});expect(s.ready()).toBe(false)});
 it('invalidates on transport loss and waits for new subscriptions after reconnect',()=>{const s=new SubscriptionReadiness();s.connection(true);subscribe(s);s.received({cmd:'suback',messageId:1,granted:[0,0]});expect(s.ready()).toBe(true);s.connection(false);s.connection(true);s.received({cmd:'suback',messageId:1,granted:[0,0]});expect(s.ready()).toBe(false);subscribe(s,2);s.received({cmd:'suback',messageId:2,granted:[0,0]});expect(s.ready()).toBe(true)});
 it('ignores older acknowledgements for replaced filters',()=>{const s=new SubscriptionReadiness();s.connection(true);subscribe(s,1,['a/#']);subscribe(s,2,['a/#']);s.received({cmd:'suback',messageId:2,granted:[128]});s.received({cmd:'suback',messageId:1,granted:[0]});expect(s.ready()).toBe(false)});
 it('does not complete unsubscribe before ACK or let it hide a new subscribe',()=>{const s=new SubscriptionReadiness();s.connection(true);subscribe(s);s.received({cmd:'suback',messageId:1,granted:[0,0]});s.sent({cmd:'unsubscribe',messageId:2,unsubscriptions:['a/#']});expect(s.ready()).toBe(false);subscribe(s,3,['a/#']);s.received({cmd:'unsuback',messageId:2,granted:[0]});expect(s.ready()).toBe(false);s.received({cmd:'suback',messageId:3,granted:[0]});expect(s.ready()).toBe(true)});
});

describe('handover readiness for input and output-only connections',()=>{
 it('accepts a connected output-only proxy without claiming an input subscription',()=>{const s=new SubscriptionReadiness();expect(s.handoverReady()).toBe(false);s.connection(true);expect(s.ready()).toBe(false);expect(s.handoverReady()).toBe(true);s.connection(false);expect(s.handoverReady()).toBe(false)});
 it('requires every pending or rejected subscription before previewing input',()=>{const s=new SubscriptionReadiness();s.connection(true);subscribe(s,1,['input/#']);expect(s.handoverReady()).toBe(false);s.received({cmd:'suback',messageId:1,granted:[128]});expect(s.handoverReady()).toBe(false);subscribe(s,2,['input/#']);s.received({cmd:'suback',messageId:2,granted:[1]});expect(s.handoverReady()).toBe(true);subscribe(s,3,['late/#']);expect(s.handoverReady()).toBe(false);s.received({cmd:'suback',messageId:3,granted:[0]});expect(s.handoverReady()).toBe(true);s.connection(false);expect(s.handoverReady()).toBe(false)});
});

it("reports each requested and granted QoS from a batched broker acknowledgement", () => {
  const state = new SubscriptionReadiness();
  state.connection(true);
  state.sent({
    cmd: "subscribe", messageId: 7,
    subscriptions: [{ topic: "state/#", qos: 0 }, { topic: "billing/#", qos: 2 }],
  });
  expect(state.snapshot().map(row => row.grantedQos)).toEqual([null, null]);
  state.received({ cmd: "suback", messageId: 7, granted: [0, 1] });
  expect(state.snapshot()).toEqual([
    { filter: "state/#", requestedQos: 0, grantedQos: 0, reasonCode: 0 },
    { filter: "billing/#", requestedQos: 2, grantedQos: 1, reasonCode: 1 },
  ]);
  state.connection(false);
  expect(state.snapshot()).toEqual([]);
});
