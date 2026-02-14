;; Frame-Gain: Decentralized Data Infrastructure Protocol
;; A smart contract for managing data streams, producers, validators, and consumers

;; Constants
(define-constant contract-owner tx-sender)
(define-constant err-owner-only (err u100))
(define-constant err-not-found (err u101))
(define-constant err-unauthorized (err u102))
(define-constant err-insufficient-funds (err u103))
(define-constant err-invalid-params (err u104))
(define-constant err-already-exists (err u105))

;; Data Variables
(define-data-var next-frame-id uint u1)
(define-data-var next-producer-id uint u1)
(define-data-var next-subscription-id uint u1)

;; Data Maps

;; Data Producers
(define-map producers
    { producer-id: uint }
    {
        owner: principal,
        name: (string-ascii 64),
        reputation-score: uint,
        total-frames: uint,
        active: bool
    }
)

;; Data Frames
(define-map data-frames
    { frame-id: uint }
    {
        producer-id: uint,
        data-hash: (buff 32),
        timestamp: uint,
        quality-score: uint,
        price-per-access: uint,
        category: (string-ascii 32),
        latency-ms: uint
    }
)

;; Validators
(define-map validators
    { validator: principal }
    {
        stake-amount: uint,
        total-validations: uint,
        successful-validations: uint,
        active: bool
    }
)

;; Subscriptions
(define-map subscriptions
    { subscription-id: uint }
    {
        consumer: principal,
        producer-id: uint,
        category: (string-ascii 32),
        price-per-frame: uint,
        balance: uint,
        active: bool,
        start-block: uint
    }
)

;; Consumer Access Records
(define-map consumer-access
    { consumer: principal, frame-id: uint }
    { accessed: bool, timestamp: uint }
)

;; Quality Scores (AQS - Adaptive Quality Scoring)
(define-map quality-metrics
    { producer-id: uint }
    {
        accuracy-score: uint,
        latency-score: uint,
        availability-score: uint,
        feedback-score: uint,
        composite-score: uint
    }
)

;; Read-only functions

(define-read-only (get-producer (producer-id uint))
    (map-get? producers { producer-id: producer-id })
)

(define-read-only (get-data-frame (frame-id uint))
    (map-get? data-frames { frame-id: frame-id })
)

(define-read-only (get-validator (validator principal))
    (map-get? validators { validator: validator })
)

(define-read-only (get-subscription (subscription-id uint))
    (map-get? subscriptions { subscription-id: subscription-id })
)

(define-read-only (get-quality-metrics (producer-id uint))
    (map-get? quality-metrics { producer-id: producer-id })
)

(define-read-only (has-access (consumer principal) (frame-id uint))
    (default-to false 
        (get accessed (map-get? consumer-access { consumer: consumer, frame-id: frame-id }))
    )
)

;; Public functions

;; Register as a data producer
(define-public (register-producer (name (string-ascii 64)))
    (let
        (
            (producer-id (var-get next-producer-id))
        )
        (asserts! (is-none (map-get? producers { producer-id: producer-id })) err-already-exists)
        (map-set producers
            { producer-id: producer-id }
            {
                owner: tx-sender,
                name: name,
                reputation-score: u50,
                total-frames: u0,
                active: true
            }
        )
        (map-set quality-metrics
            { producer-id: producer-id }
            {
                accuracy-score: u50,
                latency-score: u50,
                availability-score: u50,
                feedback-score: u50,
                composite-score: u50
            }
        )
        (var-set next-producer-id (+ producer-id u1))
        (ok producer-id)
    )
)

;; Publish a data frame
(define-public (publish-frame 
    (producer-id uint)
    (data-hash (buff 32))
    (price-per-access uint)
    (category (string-ascii 32))
    (latency-ms uint)
)
    (let
        (
            (frame-id (var-get next-frame-id))
            (producer (unwrap! (map-get? producers { producer-id: producer-id }) err-not-found))
            (quality (unwrap! (map-get? quality-metrics { producer-id: producer-id }) err-not-found))
        )
        (asserts! (is-eq (get owner producer) tx-sender) err-unauthorized)
        (asserts! (get active producer) err-unauthorized)
        (map-set data-frames
            { frame-id: frame-id }
            {
                producer-id: producer-id,
                data-hash: data-hash,
                timestamp: block-height,
                quality-score: (get composite-score quality),
                price-per-access: price-per-access,
                category: category,
                latency-ms: latency-ms
            }
        )
        (map-set producers
            { producer-id: producer-id }
            (merge producer { total-frames: (+ (get total-frames producer) u1) })
        )
        (var-set next-frame-id (+ frame-id u1))
        (ok frame-id)
    )
)

;; Register as a validator with stake
(define-public (register-validator (stake-amount uint))
    (begin
        (asserts! (> stake-amount u0) err-invalid-params)
        (try! (stx-transfer? stake-amount tx-sender (as-contract tx-sender)))
        (map-set validators
            { validator: tx-sender }
            {
                stake-amount: stake-amount,
                total-validations: u0,
                successful-validations: u0,
                active: true
            }
        )
        (ok true)
    )
)

;; Create a subscription
(define-public (create-subscription
    (producer-id uint)
    (category (string-ascii 32))
    (initial-balance uint)
)
    (let
        (
            (subscription-id (var-get next-subscription-id))
            (producer (unwrap! (map-get? producers { producer-id: producer-id }) err-not-found))
        )
        (asserts! (get active producer) err-unauthorized)
        (asserts! (> initial-balance u0) err-invalid-params)
        (try! (stx-transfer? initial-balance tx-sender (as-contract tx-sender)))
        (map-set subscriptions
            { subscription-id: subscription-id }
            {
                consumer: tx-sender,
                producer-id: producer-id,
                category: category,
                price-per-frame: u100,
                balance: initial-balance,
                active: true,
                start-block: block-height
            }
        )
        (var-set next-subscription-id (+ subscription-id u1))
        (ok subscription-id)
    )
)

;; Access a data frame (pay-per-use)
(define-public (access-frame (frame-id uint))
    (let
        (
            (frame (unwrap! (map-get? data-frames { frame-id: frame-id }) err-not-found))
            (producer (unwrap! (map-get? producers { producer-id: (get producer-id frame) }) err-not-found))
            (price (get price-per-access frame))
        )
        (try! (stx-transfer? price tx-sender (get owner producer)))
        (map-set consumer-access
            { consumer: tx-sender, frame-id: frame-id }
            { accessed: true, timestamp: block-height }
        )
        (ok true)
    )
)

;; Update quality metrics (AQS)
(define-public (update-quality-score
    (producer-id uint)
    (accuracy uint)
    (latency uint)
    (availability uint)
    (feedback uint)
)
    (let
        (
            (validator-info (unwrap! (map-get? validators { validator: tx-sender }) err-unauthorized))
            (composite (/ (+ accuracy latency availability feedback) u4))
        )
        (asserts! (get active validator-info) err-unauthorized)
        (map-set quality-metrics
            { producer-id: producer-id }
            {
                accuracy-score: accuracy,
                latency-score: latency,
                availability-score: availability,
                feedback-score: feedback,
                composite-score: composite
            }
        )
        (map-set validators
            { validator: tx-sender }
            (merge validator-info { 
                total-validations: (+ (get total-validations validator-info) u1),
                successful-validations: (+ (get successful-validations validator-info) u1)
            })
        )
        (ok composite)
    )
)

;; Top up subscription balance
(define-public (topup-subscription (subscription-id uint) (amount uint))
    (let
        (
            (subscription (unwrap! (map-get? subscriptions { subscription-id: subscription-id }) err-not-found))
        )
        (asserts! (is-eq (get consumer subscription) tx-sender) err-unauthorized)
        (try! (stx-transfer? amount tx-sender (as-contract tx-sender)))
        (map-set subscriptions
            { subscription-id: subscription-id }
            (merge subscription { balance: (+ (get balance subscription) amount) })
        )
        (ok true)
    )
)

;; Deactivate producer
(define-public (deactivate-producer (producer-id uint))
    (let
        (
            (producer (unwrap! (map-get? producers { producer-id: producer-id }) err-not-found))
        )
        (asserts! (is-eq (get owner producer) tx-sender) err-unauthorized)
        (map-set producers
            { producer-id: producer-id }
            (merge producer { active: false })
        )
        (ok true)
    )
)