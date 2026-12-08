/**
 * @license
 * Copyright 2022-2026 Matter.js Authors
 * SPDX-License-Identifier: Apache-2.0
 */

import { ReadResult } from "#action/response/ReadResult.js";
import type { ActiveSubscription } from "#action/response/SubscribeResult.js";
import { SubscriptionId } from "#interaction/Subscription.js";
import { PeerAddress, PeerAddressMap } from "#peer/PeerAddress.js";
import type { SecureSession } from "#session/SecureSession.js";
import {
    BasicSet,
    createPromise,
    Diagnostic,
    Duration,
    Environment,
    Environmental,
    InternalError,
    Lifetime,
    Logger,
    Millis,
    Observable,
    Seconds,
    Time,
    Timer,
    Timestamp,
} from "@matter/general";
import { ClientSubscription } from "./ClientSubscription.js";
import type { PeerSubscription } from "./PeerSubscription.js";

const logger = Logger.get("ClientSubscriptions");

/** How long a peer that returned on a new session has to report on a subscription we hold before we replace it. */
const RESUME_GRACE = Seconds(30);

interface ResumeCheck {
    timer: Timer;

    /** Creation time of the newest session over which the peer reported an unknown subscription. */
    returnedAt: Timestamp;
}

/**
 * A managed set of {@link ActiveSubscription} instances.
 */
export class ClientSubscriptions implements Lifetime.Owner {
    #lifetime: Lifetime;
    #active = new BasicSet<ClientSubscription>();
    #peers = new PeerAddressMap<Map<number, PeerSubscription>>();
    #resumeChecks = new PeerAddressMap<ResumeCheck>();

    /**
     * Until when a peer may still report a subscription we closed, on the clock of `Time.nowUs`.  A subscription that
     * does not keep the peer's other subscriptions removes the entry.
     */
    #closedMayReportUntil = new PeerAddressMap<Timestamp>();
    #timeout?: Timer;
    #blocked = false;
    #inFlightCount = 0;
    #inFlightDrained?: { promise: Promise<void>; resolver: () => void };
    #readingAbort = new AbortController();

    constructor(lifetime: Lifetime.Owner) {
        this.#lifetime = lifetime.join("client subscriptions");
    }

    static [Environmental.create](env: Environment) {
        const instance = new ClientSubscriptions(env);
        env.set(ClientSubscriptions, instance);
        return instance;
    }

    join(...name: unknown[]) {
        return this.#lifetime.join(...name);
    }

    /**
     * Whether new data report processing is blocked.
     */
    get isBlocked() {
        return this.#blocked;
    }

    /**
     * Abort signal that fires when {@link blockNewActivity} is called.  Pass to exchange read operations so in-flight
     * data report reads terminate promptly instead of waiting for the full report to complete.
     */
    get readingAbortSignal(): AbortSignal {
        return this.#readingAbort.signal;
    }

    /**
     * Block new data report processing, abort in-flight reads, and await their completion.
     *
     * The block flag and abort signal fire synchronously so callers in sync contexts (e.g. abort handlers) take
     * immediate effect.  The returned promise resolves once every in-flight read has finished.
     */
    async blockNewActivity() {
        if (this.#blocked) {
            // A concurrent caller (e.g. close() after the abort handler) must still wait for the drain
            if (this.#inFlightDrained) {
                await this.#inFlightDrained.promise;
            }
            return;
        }
        this.#blocked = true;
        this.#readingAbort.abort();

        if (this.#inFlightCount > 0) {
            const { promise, resolver } = createPromise<void>();
            this.#inFlightDrained = { promise, resolver };
            await promise;
        }
    }

    /**
     * Track an in-flight data report read.  Must be called synchronously before the first await in the handler so
     * there is no gap between the {@link isBlocked} check and the tracking.  Use with `using` to guarantee cleanup:
     *
     * ```ts
     * using _reading = subscriptions.beginReading();
     * await handleExchange(exchange);
     * ```
     */
    beginReading(): Disposable {
        this.#inFlightCount++;

        return {
            [Symbol.dispose]: () => {
                if (this.#inFlightCount <= 0) {
                    throw new InternalError("reading disposed without matching beginReading");
                }

                this.#inFlightCount--;

                if (this.#inFlightCount === 0 && this.#inFlightDrained) {
                    this.#inFlightDrained.resolver();
                    this.#inFlightDrained = undefined;
                }
            },
        };
    }

    /**
     * Register a user-facing {@link ClientSubscription}.
     */
    addActive(subscription: ClientSubscription) {
        this.#active.add(subscription);
    }

    /**
     * Register a {@link PeerSubscription}.
     */
    addPeer(subscription: PeerSubscription) {
        let forPeer = this.#peers.get(subscription.peer);
        if (forPeer === undefined) {
            this.#peers.set(subscription.peer, (forPeer = new Map()));
        }
        forPeer.set(subscription.subscriptionId, subscription);

        if (!subscription.request.keepSubscriptions) {
            // The peer ended every other subscription of ours when it accepted this one
            this.#closedMayReportUntil.delete(subscription.peer);
        }

        this.resetTimer();
    }

    /**
     * Retrieve a {@link PeerSubscription} by ID.
     */
    getPeer(address: PeerAddress, id: SubscriptionId) {
        return this.#peers.get(address)?.get(id);
    }

    /**
     * Emits when a report the peer pushes starts arriving on one of its subscriptions, with the session it arrived
     * over.  A priming report returned inline in the subscribe exchange does not emit.
     */
    readonly reportStarted = Observable<[session: SecureSession]>(error =>
        logger.warn("Unhandled error in reportStarted observer:", error),
    );

    /**
     * Handles a report the peer pushed over `session` for a subscription ID that is not registered.
     *
     * A peer that persists subscriptions, as CHIP devices do, resumes them after a restart over a new session and
     * reports on each at once.  A peer may have persisted subscriptions we replaced earlier but not the one we hold.
     * Such a peer never reports on the held subscription again, and without this check only
     * {@link PeerSubscription.timeout} would end it.
     *
     * A check starts only when both of these hold:
     *
     * - `session` was created after a held subscription of the peer was last served
     *   ({@link PeerSubscription.servedAt}).  A peer that kept its sessions reports over a session older than that.
     * - The peer cannot still hold a subscription we closed ourselves.  It reports such a subscription until our
     *   status tells it to stop, which says nothing about the subscriptions we hold.
     *
     * After {@link RESUME_GRACE} each held subscription of the peer is decided:
     *
     * | Subscription                                         | Action                          |
     * |------------------------------------------------------|---------------------------------|
     * | established after the session was created            | keep                            |
     * | a report started on it after the session was created | keep                            |
     * | neither                                              | close, so its owner replaces it |
     *
     * A check leaves no subscription that was last served before the session was created, so one session causes at
     * most one replacement.  A report for an unknown ID over a still newer session restarts the wait of a running
     * check, so a peer that returns again and again causes at most one replacement per {@link RESUME_GRACE}.
     *
     * @see {@link MatterSpecification.v161.Core} § 8.5
     */
    unknownSubscriptionReported(session: SecureSession) {
        if (this.#blocked) {
            return;
        }

        const peer = session.peerAddress;
        const returnedAt = session.createdAt;
        if (!this.#servedBefore(peer, returnedAt).length) {
            return;
        }
        if ((this.#closedMayReportUntil.get(peer) ?? 0) > Time.nowUs) {
            return;
        }

        let check = this.#resumeChecks.get(peer);
        if (check === undefined) {
            const timer = Time.getTimer("Subscription resume grace", RESUME_GRACE, () =>
                this.#resumeGraceExpired(peer),
            );
            this.#resumeChecks.set(peer, (check = { timer, returnedAt }));
        } else if (check.returnedAt >= returnedAt) {
            return;
        } else {
            check.timer.stop();
            check.returnedAt = returnedAt;
        }
        check.timer.start();

        logger.info(
            "Peer",
            peer.toString(),
            "reported an unknown subscription over a new session; waiting",
            Diagnostic.strong(Duration.format(RESUME_GRACE)),
            "for it to resume our subscriptions",
        );
    }

    /**
     * Close all {@link PeerSubscription}s for a specific peer, triggering re-subscription.
     */
    closeForPeer(address: PeerAddress) {
        const forPeer = this.#peers.get(address);
        if (forPeer) {
            for (const subscription of [...forPeer.values()]) {
                subscription.close();
            }
            this.resetTimer();
        }
    }

    /**
     * Unregister a subscription.  Stops the timeout timer once no {@link PeerSubscription} remains.
     */
    delete(subscription: ClientSubscription) {
        const forPeer = this.#peers.get(subscription.peer);
        const closed = forPeer?.get(subscription.subscriptionId);
        if (forPeer !== undefined && closed !== undefined) {
            forPeer.delete(subscription.subscriptionId);

            // The peer learns of the close from our status to its next report, which it sends within the timeout
            const mayReportUntil = Timestamp(Time.nowUs + closed.timeout);
            if ((this.#closedMayReportUntil.get(subscription.peer) ?? 0) < mayReportUntil) {
                this.#closedMayReportUntil.set(subscription.peer, mayReportUntil);
            }

            if (!forPeer.size) {
                this.#peers.delete(subscription.peer);
                this.#endResumeCheck(subscription.peer);
            }
        }
        this.#active.delete(subscription);
        if (!this.#peers.size) {
            this.#timeout?.stop();
        }
    }

    /**
     * Iterate over active subscriptions.
     */
    [Symbol.iterator]() {
        return this.#active[Symbol.iterator]();
    }

    /**
     * Terminate all subscriptions.  Also blocks and drains in-flight data report reads so that no new data is
     * processed after this method returns.
     */
    async close() {
        using _closing = this.#lifetime.closing();

        // Block new reads, abort in-flight ones, and wait for them to finish before tearing down subscriptions.
        // This is also called from the runtime abort handler; the idempotency guard in blockNewActivity prevents
        // double-execution regardless of which path runs first.
        await this.blockNewActivity();

        if (this.#timeout) {
            this.#timeout.stop();
            this.#timeout = undefined;
        }
        for (const peer of [...this.#resumeChecks.keys()]) {
            this.#endResumeCheck(peer);
        }

        for (const subscription of this.#active) {
            subscription.close();
        }

        try {
            await this.#active.empty;
        } finally {
            this.reportStarted[Symbol.dispose]();
        }
    }

    /** The subscriptions of `peer` that were last served before `time`. */
    #servedBefore(peer: PeerAddress, time: Timestamp) {
        return [...(this.#peers.get(peer)?.values() ?? [])].filter(subscription => subscription.servedAt < time);
    }

    #endResumeCheck(peer: PeerAddress) {
        this.#resumeChecks.get(peer)?.timer.stop();
        this.#resumeChecks.delete(peer);
    }

    #resumeGraceExpired(peer: PeerAddress) {
        const check = this.#resumeChecks.get(peer);
        this.#endResumeCheck(peer);
        if (check === undefined || this.#blocked) {
            return;
        }

        const notResumed = this.#servedBefore(peer, check.returnedAt);
        if (!notResumed.length) {
            logger.debug("Peer", peer.toString(), "resumed its subscriptions on the new session");
            return;
        }
        for (const subscription of notResumed) {
            subscription.notResumed(RESUME_GRACE);
        }
        this.resetTimer();
    }

    /**
     * Restart the timeout timer for the current set of active subscriptions.
     */
    resetTimer() {
        if (this.#blocked) {
            this.#timeout?.stop();
            return;
        }

        const now = Time.nowUs;
        let nextTimeoutAt: Timestamp | undefined;

        // Process each subscription
        for (const peer of this.#peers.values()) {
            for (const subscription of peer.values()) {
                // If reading data reports, ignore for timeout purposes
                if (subscription.isReading) {
                    continue;
                }

                // Update timeout or expire if timed out
                let { timeoutAt } = subscription;
                if (timeoutAt === undefined) {
                    // Set timeout time
                    timeoutAt = subscription.timeoutAt = Timestamp(now + subscription.timeout);
                } else if (timeoutAt <= now) {
                    // Timeout
                    subscription.timedOut();
                    continue;
                }

                // If this is the earliest timeout, record
                if (nextTimeoutAt === undefined || nextTimeoutAt > timeoutAt) {
                    nextTimeoutAt = timeoutAt;
                }
            }
        }

        // If no subscriptions require timeout, disable timer
        if (nextTimeoutAt === undefined) {
            this.#timeout?.stop();
            return;
        }

        // Create or update timer if not set for correct interval
        if (this.#timeout) {
            this.#timeout?.stop();
            this.#timeout.interval = Millis(nextTimeoutAt - now);
        } else {
            this.#timeout = Time.getTimer(
                "Subscription timeout",
                Millis(nextTimeoutAt - now),
                this.resetTimer.bind(this),
            );
        }
        this.#timeout.start();
    }
}

export namespace ClientSubscriptions {
    export interface Listener {
        (reports: AsyncIterable<ReadResult.Chunk>): Promise<void>;
    }
}
