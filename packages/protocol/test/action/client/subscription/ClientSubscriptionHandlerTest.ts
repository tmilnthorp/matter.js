/**
 * @license
 * Copyright 2022-2026 Matter.js Authors
 * SPDX-License-Identifier: Apache-2.0
 */

import type { SustainedClientSubscribe } from "#action/client/subscription/ClientSubscribe.js";
import { ClientSubscriptionHandler } from "#action/client/subscription/ClientSubscriptionHandler.js";
import { ClientSubscriptions } from "#action/client/subscription/ClientSubscriptions.js";
import { PeerSubscription } from "#action/client/subscription/PeerSubscription.js";
import { SustainedSubscription } from "#action/client/subscription/SustainedSubscription.js";
import { Subscribe } from "#action/request/Subscribe.js";
import { FabricManager } from "#fabric/FabricManager.js";
import { MessageType } from "#interaction/InteractionMessenger.js";
import { PeerAckMissingError, PeerMessageMissingError, PeerUnresponsiveError } from "#peer/PeerCommunicationError.js";
import type { MessageExchange } from "#protocol/MessageExchange.js";
import type { NodeSession } from "#session/NodeSession.js";
import { SessionManager } from "#session/SessionManager.js";
import { SessionParameters } from "#session/SessionParameters.js";
import {
    AbortedError,
    Entropy,
    InternalError,
    Lifetime,
    MemoryStorageDriver,
    Minutes,
    RetrySchedule,
    Seconds,
    StandardCrypto,
    StorageContext,
} from "@matter/general";
import { Specification } from "@matter/model";
import { NodeId, TlvDataReport } from "@matter/types";

const SUBSCRIPTION_ID = 1;
const UNKNOWN_SUBSCRIPTION_ID = 0x1683b97a;
const RESUME_GRACE_TIMER = "Subscription resume grace";

async function aSession(): Promise<NodeSession> {
    const storage = new MemoryStorageDriver();
    storage.initialize();

    const sessions = new SessionManager({
        parameters: SessionParameters.defaults,
        fabrics: new FabricManager(new StandardCrypto()),
        storage: new StorageContext(storage, ["sessions"]),
    });
    await sessions.construction.ready;

    return sessions.createSecureSession({
        id: 100,
        fabric: undefined,
        peerNodeId: NodeId(1),
        peerSessionId: 0x8d4b,
        sharedSecret: new Uint8Array(),
        salt: new Uint8Array(),
        isInitiator: false,
        isResumption: false,
    });
}

/**
 * An exchange that delivers a keepalive report, in two chunks when {@link chunked}, and settles each StatusResponse we
 * send with {@link statusSent}.  With {@link nextChunk} the exchange delivers only the first of two chunks and waits for
 * the second with {@link nextChunk}.
 */
function keepaliveExchange(
    session: NodeSession,
    statusSent: () => Promise<void>,
    chunked: boolean,
    nextChunk?: () => Promise<never>,
    subscriptionId = SUBSCRIPTION_ID,
) {
    const chunk = (moreChunkedMessages: boolean) => ({
        packetHeader: {},
        payloadHeader: { messageType: MessageType.ReportData },
        payload: TlvDataReport.encode({
            interactionModelRevision: Specification.INTERACTION_MODEL_REVISION,
            subscriptionId,
            suppressResponse: false,
            moreChunkedMessages,
        }),
    });
    const messages = nextChunk ? [chunk(true)] : chunked ? [chunk(true), chunk(false)] : [chunk(false)];

    return {
        maxPayloadSize: 1200,
        via: "test",
        channel: { session },
        send: (messageType: number) => (messageType === MessageType.StatusResponse ? statusSent() : undefined),
        nextMessage: async () => messages.shift() ?? nextChunk?.(),
        close: async () => {},
    } as unknown as MessageExchange;
}

async function receiveKeepalive(
    statusSent: (subscriptions: ClientSubscriptions) => Promise<void>,
    {
        chunked = false,
        compactPriming = true,
        nextChunk,
    }: {
        chunked?: boolean;
        compactPriming?: boolean;
        nextChunk?: (subscriptions: ClientSubscriptions) => Promise<never>;
    } = {},
) {
    const session = await aSession();
    const subscriptions = new ClientSubscriptions(Lifetime("test client subscriptions"));
    const subscription = new PeerSubscription({
        request: Subscribe({}),
        peer: session.peerAddress,
        closed: () => subscriptions.delete(subscription),
        lifetime: subscriptions,
        response: {
            subscriptionId: SUBSCRIPTION_ID,
            interactionModelRevision: Specification.INTERACTION_MODEL_REVISION,
            maxInterval: 300,
        },
        maxPeerResponseTime: Seconds(10),
        compactPriming,
    });
    subscriptions.addPeer(subscription);

    const exchange = keepaliveExchange(
        session,
        () => statusSent(subscriptions),
        chunked,
        nextChunk && (() => nextChunk(subscriptions)),
    );
    const error = await new ClientSubscriptionHandler(subscriptions).onNewExchange(exchange).then(
        () => undefined,
        (error: unknown) => error,
    );

    const { isClosed } = subscription;
    await subscriptions.close();
    return { isClosed, error };
}

const acknowledged = async () => {};

/** How {@link MessageExchange.nextMessage} fails when the peer sends nothing before the receive timeout. */
const chunkMissing = () =>
    Promise.reject(new AbortedError(undefined, { cause: new PeerMessageMissingError(Seconds(35)) }));

const ackMissing = () => Promise.reject(new PeerAckMissingError(Seconds(60)));

/**
 * A registry with its handler and one peer.  Each session and each subscription is created at the current mock time.
 */
async function aPeer() {
    const storage = new MemoryStorageDriver();
    storage.initialize();

    const sessions = new SessionManager({
        parameters: SessionParameters.defaults,
        fabrics: new FabricManager(new StandardCrypto()),
        storage: new StorageContext(storage, ["sessions"]),
    });
    await sessions.construction.ready;

    const subscriptions = new ClientSubscriptions(Lifetime("test client subscriptions"));
    const handler = new ClientSubscriptionHandler(subscriptions);

    let nextSessionId = 100;
    const newSession = () =>
        sessions.createSecureSession({
            id: nextSessionId++,
            fabric: undefined,
            peerNodeId: NodeId(1),
            peerSessionId: 0x8d4b,
            sharedSecret: new Uint8Array(),
            salt: new Uint8Array(),
            isInitiator: false,
            isResumption: false,
        });
    const { peerAddress } = await newSession();

    let nextSubscriptionId = SUBSCRIPTION_ID;
    const subscribe = (request = Subscribe({})) => {
        const subscription = new PeerSubscription({
            request,
            peer: peerAddress,
            closed: () => subscriptions.delete(subscription),
            lifetime: subscriptions,
            response: {
                subscriptionId: nextSubscriptionId++,
                interactionModelRevision: Specification.INTERACTION_MODEL_REVISION,
                maxInterval: 3600,
            },
            maxPeerResponseTime: Seconds(10),
        });
        subscriptions.addPeer(subscription);
        return subscription;
    };

    /** The peer pushes a keepalive report for {@link subscriptionId} over {@link session}. */
    const report = (session: NodeSession, subscriptionId: number) =>
        handler.onNewExchange(keepaliveExchange(session, acknowledged, false, undefined, subscriptionId));

    return { subscriptions, newSession, subscribe, report, peerAddress };
}

describe("ClientSubscriptionHandler", () => {
    beforeEach(() => MockTime.reset());

    it("closes a subscription whose report status the peer never acknowledged", async () => {
        const { isClosed } = await receiveKeepalive(ackMissing);

        expect(isClosed).true;
    });

    it("keeps a subscription without compact priming whose final report status the peer never acknowledged", async () => {
        const { isClosed } = await receiveKeepalive(ackMissing, { compactPriming: false });

        expect(isClosed).false;
    });

    it("closes a subscription whose status to a report chunk the peer never acknowledged", async () => {
        const { isClosed, error } = await receiveKeepalive(ackMissing, { chunked: true, compactPriming: false });

        expect(error).undefined;
        expect(isClosed).true;
    });

    it("keeps a subscription whose report status the peer acknowledged", async () => {
        const { isClosed } = await receiveKeepalive(acknowledged);

        expect(isClosed).false;
    });

    it("keeps a subscription when the report status fails for another reason", async () => {
        const { isClosed } = await receiveKeepalive(() => Promise.reject(new PeerUnresponsiveError()));

        expect(isClosed).false;
    });

    it("closes a subscription whose peer acknowledged our status to a chunk but sent no next chunk", async () => {
        const { isClosed, error } = await receiveKeepalive(acknowledged, {
            compactPriming: false,
            nextChunk: chunkMissing,
        });

        expect(error).undefined;
        expect(isClosed).true;
    });

    it("keeps a subscription when waiting for the next chunk fails for another reason", async () => {
        const { isClosed, error } = await receiveKeepalive(acknowledged, {
            nextChunk: () => Promise.reject(new PeerUnresponsiveError()),
        });

        expect(error).instanceOf(PeerUnresponsiveError);
        expect(isClosed).false;
    });

    it("keeps a subscription whose next chunk goes missing during shutdown", async () => {
        let blocked: Promise<void> | undefined;
        const { isClosed } = await receiveKeepalive(acknowledged, {
            nextChunk: subscriptions => {
                blocked = subscriptions.blockNewActivity();
                return chunkMissing();
            },
        });
        await blocked;

        expect(isClosed).false;
    });

    it("keeps a subscription whose report status goes unacknowledged during shutdown", async () => {
        let blocked: Promise<void> | undefined;
        const { isClosed } = await receiveKeepalive(subscriptions => {
            blocked = subscriptions.blockNewActivity();
            return ackMissing();
        });
        await blocked;

        expect(isClosed).false;
    });

    describe("after a report for an unknown subscription ID", () => {
        let timersBefore: number;

        beforeEach(() => {
            timersBefore = MockTime.timerCountFor(RESUME_GRACE_TIMER);
        });

        /** The number of waits for a peer to resume its subscriptions that this test started and that still run. */
        const waits = () => MockTime.timerCountFor(RESUME_GRACE_TIMER) - timersBefore;

        it("closes a subscription the peer does not resume after it returned on a new session", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const subscription = subscribe();

            await MockTime.advance(Minutes(16));
            const returned = await newSession();
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);

            await MockTime.advance(Seconds(29));
            expect(subscription.isClosed).false;

            await MockTime.advance(Seconds(1));
            expect(subscription.isClosed).true;
            expect(subscriptions.getPeer(subscription.peer, subscription.subscriptionId)).undefined;

            await subscriptions.close();
        });

        it("keeps a subscription the peer resumes on the new session", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const subscription = subscribe();

            await MockTime.advance(Minutes(16));
            const returned = await newSession();
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);
            await MockTime.advance(Seconds(10));
            await report(returned, subscription.subscriptionId);

            await MockTime.advance(Minutes(5));
            expect(subscription.isClosed).false;
            expect(waits()).equal(0);

            await subscriptions.close();
        });

        it("closes only the subscriptions the peer does not resume", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const resumed = subscribe();
            const notResumed = subscribe();

            await MockTime.advance(Minutes(16));
            const returned = await newSession();
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);
            await report(returned, resumed.subscriptionId);

            await MockTime.advance(Seconds(30));
            expect(resumed.isClosed).false;
            expect(notResumed.isClosed).true;

            await subscriptions.close();
        });

        it("keeps a subscription of a peer that reports over the session the subscription was established on", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const session = await newSession();
            await MockTime.advance(Seconds(1));
            const subscription = subscribe();

            await MockTime.advance(Minutes(16));
            await report(session, UNKNOWN_SUBSCRIPTION_ID);

            expect(waits()).equal(0);
            await MockTime.advance(Minutes(5));
            expect(subscription.isClosed).false;

            await subscriptions.close();
        });

        it("keeps a subscription that received a report after the session was created", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const subscription = subscribe();
            const established = await newSession();

            await MockTime.advance(Minutes(16));
            const newer = await newSession();
            await MockTime.advance(Seconds(1));
            await report(established, subscription.subscriptionId);
            await report(newer, UNKNOWN_SUBSCRIPTION_ID);

            expect(waits()).equal(0);
            await MockTime.advance(Minutes(5));
            expect(subscription.isClosed).false;

            await subscriptions.close();
        });

        it("waits once for several unknown subscription IDs over one session", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const subscription = subscribe();

            await MockTime.advance(Minutes(16));
            const returned = await newSession();
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);
            await MockTime.advance(Seconds(10));
            await report(returned, UNKNOWN_SUBSCRIPTION_ID + 1);
            await MockTime.advance(Seconds(10));
            await report(returned, UNKNOWN_SUBSCRIPTION_ID + 2);
            expect(waits()).equal(1);

            await MockTime.advance(Seconds(10));
            expect(subscription.isClosed).true;
            expect(waits()).equal(0);

            await subscriptions.close();
        });

        it("restarts the wait when the peer returns again on a newer session", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            let closed = 0;
            const request = Subscribe({});
            request.closed = () => closed++;
            const subscription = subscribe(request);

            await MockTime.advance(Minutes(16));
            await report(await newSession(), UNKNOWN_SUBSCRIPTION_ID);
            await MockTime.advance(Seconds(20));
            await report(await newSession(), UNKNOWN_SUBSCRIPTION_ID);
            expect(waits()).equal(1);

            await MockTime.advance(Seconds(29));
            expect(subscription.isClosed).false;

            await MockTime.advance(Seconds(1));
            expect(subscription.isClosed).true;
            expect(closed).equal(1);
            expect(waits()).equal(0);

            await subscriptions.close();
        });

        it("keeps the replacement when the peer reports the unknown ID again over the same session", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            subscribe();

            await MockTime.advance(Minutes(16));
            const returned = await newSession();
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);
            await MockTime.advance(Seconds(30));
            const replacement = subscribe(Subscribe({ keepSubscriptions: false }));

            await MockTime.advance(Minutes(1));
            await report(returned, UNKNOWN_SUBSCRIPTION_ID);

            expect(waits()).equal(0);
            await MockTime.advance(Minutes(5));
            expect(replacement.isClosed).false;

            await subscriptions.close();
        });

        it("keeps a subscription while the peer may still report a subscription we closed", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const kept = subscribe();
            const closedByUs = subscribe(Subscribe({ keepSubscriptions: true }));

            await MockTime.advance(Minutes(16));
            closedByUs.close();
            await MockTime.advance(Minutes(1));
            await report(await newSession(), closedByUs.subscriptionId);

            expect(waits()).equal(0);
            await MockTime.advance(Minutes(5));
            expect(kept.isClosed).false;

            await subscriptions.close();
        });

        it("closes a subscription that ended the subscriptions we closed before and that the peer does not resume", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const closedByUs = subscribe();
            closedByUs.close();
            const subscription = subscribe(Subscribe({ keepSubscriptions: false }));

            await MockTime.advance(Minutes(16));
            await report(await newSession(), closedByUs.subscriptionId);

            await MockTime.advance(Seconds(30));
            expect(subscription.isClosed).true;

            await subscriptions.close();
        });

        it("stops the wait when the registry closes", async () => {
            const { subscriptions, newSession, subscribe, report } = await aPeer();
            const subscription = subscribe();

            await MockTime.advance(Minutes(16));
            await report(await newSession(), UNKNOWN_SUBSCRIPTION_ID);
            expect(waits()).equal(1);

            await subscriptions.close();
            expect(waits()).equal(0);
            expect(subscription.isClosed).false;
        });

        it("makes a sustained subscription subscribe again 30 seconds after the peer returned", async () => {
            const { subscriptions, newSession, subscribe, report, peerAddress } = await aPeer();
            const established = new Array<PeerSubscription>();
            let probes = 0;
            const sustained = new SustainedSubscription({
                request: { sustain: true } as SustainedClientSubscribe,
                peer: peerAddress,
                closed: () => {},
                lifetime: subscriptions,
                subscribe: async request => {
                    const subscription = subscribe(request);
                    established.push(subscription);
                    return subscription;
                },
                read: () => {
                    throw new InternalError("The subscription has no bootstrap read");
                },
                probe: async () => {
                    probes++;
                    return true;
                },
                retries: new RetrySchedule({ randomUint32: 0 } as Entropy, SustainedSubscription.DefaultRetrySchedule),
            });
            await MockTime.resolve(sustained.active, { macrotasks: true });
            expect(established.length).equal(1);

            await MockTime.advance(Minutes(16));
            await report(await newSession(), UNKNOWN_SUBSCRIPTION_ID);
            await MockTime.advance(Seconds(29));
            expect(established[0].isClosed).false;
            await MockTime.advance(Seconds(1));
            expect(established[0].isClosed).true;

            await MockTime.resolve(sustained.inactive, { macrotasks: true });
            await MockTime.resolve(sustained.active, { macrotasks: true });
            expect(probes).equal(1);
            expect(established.length).equal(2);
            expect(established[1].isClosed).false;
            expect(sustained.subscriptionId).equal(established[1].subscriptionId);

            sustained.close();
            await MockTime.resolve(sustained.done, { macrotasks: true });
            await subscriptions.close();
        });
    });
});
