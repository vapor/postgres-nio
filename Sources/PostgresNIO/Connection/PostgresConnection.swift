import Atomics
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
#if canImport(Network)
import NIOTransportServices
#endif
import NIOSSL
import Logging
import Tracing

/// A Postgres connection. Use it to run queries against a Postgres server.
///
/// Thread safety is achieved by dispatching all access to shared state onto the underlying EventLoop.
public final class PostgresConnection: Sendable {
    /// A Postgres connection ID.
    public typealias ID = Int

    /// The connection's underlying channel
    ///
    /// This should be private, but it is needed for `PostgresConnection` compatibility.
    internal let channel: any Channel

    /// The underlying `EventLoop` of both the connection and its channel.
    public var eventLoop: any EventLoop {
        return self.channel.eventLoop
    }

    public var closeFuture: EventLoopFuture<Void> {
        return self.channel.closeFuture
    }

    /// A logger to use for background events.
    public var logger: Logger {
        get {
            self._logger
        }
        set {
            // ignore
        }
    }

    private let internalListenID = ManagedAtomic(0)

    public var isClosed: Bool {
        return !self.channel.isActive
    }

    /// Wait for all submitted statements to drain, including cancelled requests.
    /// Returns true only if PostgreSQL reports an idle transaction state. The caller
    /// must stop admitting new work while deciding whether to reuse the connection.
    public func waitForReadyForQuery() -> EventLoopFuture<Bool> {
        self.eventLoop.flatSubmit {
            guard self.channel.isActive,
                let handler = try? self.channel.pipeline.syncOperations.handler(type: PostgresChannelHandler.self)
            else { return self.eventLoop.makeSucceededFuture(false) }
            return handler.waitForReadyForQuery()
        }
    }

    public let id: ID

    private let _logger: Logger
    let tracing: PostgresTracing
    let metrics: PostgresMetrics

    init(channel: any Channel, connectionID: ID, logger: Logger, metrics: PostgresMetrics, tracing: PostgresTracing) {
        self.channel = channel
        self.id = connectionID
        self._logger = logger
        self.metrics = metrics
        self.tracing = tracing
    }

    deinit {
        assert(self.isClosed, "PostgresConnection deinitialized before being closed.")
    }

    /// Connect to the Postgres server described by `configuration` — negotiate
    /// TLS (if configured), send the startup message, and authenticate — then
    /// remove PostgresNIO's handlers, returning the authenticated channel for the
    /// caller to drive with its own pipeline. Any TLS handler and the socket are
    /// left in place; only PostgresNIO's own protocol handlers are removed. This
    /// lets a caller reuse PostgresNIO's TCP/TLS/startup/authentication (including
    /// SCRAM-SHA-256) and then speak a protocol PostgresNIO does not implement —
    /// for example, streaming replication.
    public static func establishAndAuthChannelWithoutPostgresHandler(
        using configuration: Configuration,
        on eventLoop: any EventLoop,
        logger: Logger
    ) -> EventLoopFuture<any Channel> {
        let configuration = InternalConfiguration(configuration)
        return eventLoop.flatSubmit {
            Self.makeChannel(on: eventLoop, configuration: configuration).flatMap { channel in
                Self.installHandlersAndStartup(
                    on: channel,
                    configuration: configuration,
                    logger: logger
                ).flatMap { () -> EventLoopFuture<any Channel> in
                    do {
                        let pipeline = channel.pipeline.syncOperations
                        let channelHandler = try pipeline.context(handlerType: PostgresChannelHandler.self)
                        let eventsHandler = try pipeline.context(handlerType: PSQLEventsHandler.self)
                        return pipeline.removeHandler(context: channelHandler)
                            .and(pipeline.removeHandler(context: eventsHandler))
                            .map { _ in channel }
                    } catch {
                        return channel.eventLoop.makeFailedFuture(error)
                    }
                }
            }
        }
    }

    func start(configuration: InternalConfiguration) -> EventLoopFuture<Void> {
        Self.installHandlersAndStartup(on: self.channel, configuration: configuration, logger: self.logger)
    }

    /// Install PostgresNIO's channel handlers on `channel` (a TLS handler first,
    /// if configured), send the startup message, and authenticate; the returned
    /// future succeeds once the connection reaches `ReadyForQuery`.
    ///
    /// Must be called on `channel.eventLoop`. Shared bring-up for
    /// ``start(configuration:)`` and ``establishAndAuthChannelWithoutPostgresHandler(using:on:logger:)``.
    static func installHandlersAndStartup(
        on channel: any Channel,
        configuration: InternalConfiguration,
        logger: Logger
    ) -> EventLoopFuture<Void> {
        // 1. configure handlers

        let configureSSLCallback: ((any Channel, PostgresChannelHandler) throws -> ())?

        switch configuration.tls.base {
        case .prefer(let context), .require(let context):
            configureSSLCallback = { channel, postgresChannelHandler in
                channel.eventLoop.assertInEventLoop()

                let sslHandler = try NIOSSLClientHandler(
                    context: context,
                    serverHostname: configuration.serverNameForTLS
                )
                try channel.pipeline.syncOperations.addHandler(sslHandler, position: .before(postgresChannelHandler))
            }
        case .disable:
            configureSSLCallback = nil
        }

        let channelHandler = PostgresChannelHandler(
            configuration: configuration,
            eventLoop: channel.eventLoop,
            logger: logger,
            configureSSLCallback: configureSSLCallback
        )

        let eventHandler = PSQLEventsHandler(logger: logger)

        // 2. add handlers

        do {
            try channel.pipeline.syncOperations.addHandler(eventHandler)
            try channel.pipeline.syncOperations.addHandler(channelHandler, position: .before(eventHandler))
        } catch {
            return channel.eventLoop.makeFailedFuture(error)
        }

        let startupFuture: EventLoopFuture<Void>
        if configuration.username == nil {
            startupFuture = eventHandler.readyForStartupFuture
        } else {
            startupFuture = eventHandler.authenticateFuture
        }

        // 3. wait for startup future to succeed.

        return startupFuture.flatMapError { error in
            // in case of an startup error, the connection must be closed and after that
            // the originating error should be surfaced

            channel.closeFuture.flatMapThrowing { _ in
                throw error
            }
        }
    }

    /// Create a new connection to a Postgres server
    ///
    /// - Parameters:
    ///   - eventLoop: The `EventLoop` the request shall be created on
    ///   - configuration: A ``Configuration`` that shall be used for the connection.
    ///   - connectionID: An `Int` id, used for metadata logging
    ///   - logger: A logger to log background events into.
    /// - Returns: A SwiftNIO `EventLoopFuture` that will provide a ``PostgresConnection``
    ///            at a later point in time.
    public static func connect(
        on eventLoop: any EventLoop,
        configuration: PostgresConnection.Configuration,
        id connectionID: ID,
        logger: Logger
    ) -> EventLoopFuture<PostgresConnection> {
        let (future, _) = self.connect(
            connectionID: connectionID,
            configuration: .init(configuration),
            logger: logger,
            on: eventLoop
        )
        return future
    }

    static func connect(
        connectionID: ID,
        configuration: PostgresConnection.InternalConfiguration,
        logger: Logger,
        on eventLoop: any EventLoop
    ) -> (EventLoopFuture<PostgresConnection>, ConnectCancelHandler) {

        var mlogger = logger
        mlogger[postgresMetadataKey: .connectionID] = "\(connectionID)"
        let logger = mlogger

        let cancelHandler = ConnectCancelHandler()
        let deadline = NIODeadline.now() + configuration.options.connectTimeout

        // Here we dispatch to the `eventLoop` first before we setup the EventLoopFuture chain, to
        // ensure all `flatMap`s are executed on the EventLoop (this means the enqueuing of the
        // callbacks).
        //
        // This saves us a number of context switches between the thread the Connection is created
        // on and the EventLoop. In addition, it eliminates all potential races between the creating
        // thread and the EventLoop.
        let future = eventLoop.flatSubmit { () -> EventLoopFuture<PostgresConnection> in
            return self.makeChannel(on: eventLoop, configuration: configuration).flatMap { channel -> EventLoopFuture<PostgresConnection> in
                // 1. check if the connection request was cancelled in the mean time.
                if let closeFuture = cancelHandler.channelConnected(channel) {
                    return closeFuture.flatMapThrowing { throw CancellationError() }
                }

                // 2. check if the deadline has elapsed
                let remaining = deadline - .now()
                guard remaining > .nanoseconds(0) else {
                    channel.close(mode: .all, promise: nil)
                    return channel.closeFuture.flatMapThrowing {
                        throw PSQLError.connectionError(underlying: ChannelError.connectTimeout(configuration.options.connectTimeout))
                    }
                }

                // 3. setup time to enforce connect deadline 
                let timeoutTask = eventLoop.scheduleTask(deadline: deadline) {
                    channel.pipeline.fireErrorCaught(
                        ChannelError.connectTimeout(configuration.options.connectTimeout)
                    )
                }

                let connection = PostgresConnection(
                    channel: channel,
                    connectionID: connectionID,
                    logger: logger,
                    metrics: PostgresMetrics(configuration: configuration, remoteAddress: channel.remoteAddress),
                    tracing: PostgresTracing(configuration: configuration, remoteAddress: channel.remoteAddress)
                )
                return connection.start(configuration: configuration).map { _ in
                    timeoutTask.cancel()
                    return connection
                }.flatMapError { error in
                    timeoutTask.cancel()
                    return eventLoop.makeFailedFuture(error)
                }
            }.flatMapErrorThrowing { error -> PostgresConnection in
                switch error {
                case is PSQLError, is CancellationError:
                    throw error
                default:
                    throw PSQLError.connectionError(underlying: error)
                }
            }
        }

        future.whenComplete { _ in cancelHandler.postgresHandshakeDone() }

        return (future, cancelHandler)
    }

    static func makeBootstrap(
        on eventLoop: any EventLoop,
        configuration: PostgresConnection.InternalConfiguration
    ) -> any NIOClientTCPBootstrapProtocol {
        #if canImport(Network)
        if let tsBootstrap = NIOTSConnectionBootstrap(validatingGroup: eventLoop) {
            return tsBootstrap.connectTimeout(configuration.options.connectTimeout)
        }
        #endif

        if let nioBootstrap = ClientBootstrap(validatingGroup: eventLoop) {
            return nioBootstrap.connectTimeout(configuration.options.connectTimeout)
        }

        fatalError("No matching bootstrap found")
    }

    private static func makeChannel(
        on eventLoop: any EventLoop,
        configuration: InternalConfiguration
    ) -> EventLoopFuture<any Channel> {
        switch configuration.connection {
        case .resolved(let address):
            return self.makeBootstrap(on: eventLoop, configuration: configuration).connect(to: address)
        case .unresolvedTCP(let host, let port):
            return self.makeBootstrap(on: eventLoop, configuration: configuration).connect(host: host, port: port)
        case .unresolvedUDS(let path):
            return self.makeBootstrap(on: eventLoop, configuration: configuration).connect(unixDomainSocketPath: path)
        case .bootstrapped(let channel):
            guard channel.isActive else {
                return eventLoop.makeFailedFuture(PSQLError.connectionError(underlying: ChannelError.alreadyClosed))
            }
            return eventLoop.makeSucceededFuture(channel)
        }
    }

    // MARK: Query

    private func queryStream(_ query: PostgresQuery, logger: Logger) -> EventLoopFuture<PSQLRowStream> {
        guard query.binds.count <= Int(UInt16.max) else {
            return self.channel.eventLoop.makeFailedFuture(PSQLError(code: .tooManyParameters, query: query))
        }
        let promise = self.channel.eventLoop.makePromise(of: PSQLRowStream.self)
        _ = self.submitQuery(query, logger: logger, promise: promise)
        return promise.futureResult
    }

    private func submitQuery(
        _ query: PostgresQuery, logger: Logger, promise: EventLoopPromise<PSQLRowStream>
    ) -> ExtendedQueryContext {
        var logger = logger
        logger[postgresMetadataKey: .connectionID] = "\(self.id)"
        let context = ExtendedQueryContext(
            query: query,
            logger: logger,
            promise: promise
        )

        // A close can remove the handler between submission and the event-loop write.
        self.channel.write(HandlerTask.extendedQuery(context)).whenFailure { error in
            promise.fail(PSQLError.clientClosedConnection(underlying: error))
        }
        return context
    }

    // MARK: Prepared statements

    func prepareStatement(_ query: String, with name: String, logger: Logger) -> EventLoopFuture<PSQLPreparedStatement> {
        let promise = self.channel.eventLoop.makePromise(of: RowDescription?.self)
        let context = ExtendedQueryContext(
            name: name,
            query: query,
            parameterTypes: .explicit([]),
            logger: logger,
            promise: promise
        )

        self.channel.write(HandlerTask.extendedQuery(context), promise: nil)
        return promise.futureResult.map { rowDescription in
            PSQLPreparedStatement(name: name, query: query, connection: self, rowDescription: rowDescription)
        }
    }

    func execute(_ executeStatement: PSQLExecuteStatement, logger: Logger) -> EventLoopFuture<PSQLRowStream> {
        guard executeStatement.binds.count <= Int(UInt16.max) else {
            return self.channel.eventLoop.makeFailedFuture(PSQLError(code: .tooManyParameters))
        }
        let promise = self.channel.eventLoop.makePromise(of: PSQLRowStream.self)
        let context = ExtendedQueryContext(
            executeStatement: executeStatement,
            logger: logger,
            promise: promise)

        self.channel.write(HandlerTask.extendedQuery(context), promise: nil)
        return promise.futureResult
    }

    func close(_ target: CloseTarget, logger: Logger) -> EventLoopFuture<Void> {
        let promise = self.channel.eventLoop.makePromise(of: Void.self)
        let context = CloseCommandContext(target: target, logger: logger, promise: promise)

        self.channel.write(HandlerTask.closeCommand(context), promise: nil)
        return promise.futureResult
    }


    /// Closes the connection to the server.
    ///
    /// - Returns: An EventLoopFuture that is succeeded once the connection is closed.
    public func close() -> EventLoopFuture<Void> {
        guard !self.isClosed else {
            return self.eventLoop.makeSucceededFuture(())
        }

        self.channel.close(mode: .all, promise: nil)
        return self.closeFuture
    }
}

// MARK: Connect

extension PostgresConnection {
    static let idGenerator = ManagedAtomic(0)

    @available(*, deprecated,
        message: "Use the new connect method that allows you to connect and authenticate in a single step",
        renamed: "connect(on:configuration:id:logger:)"
    )
    public static func connect(
        to socketAddress: SocketAddress,
        tlsConfiguration: TLSConfiguration? = nil,
        serverHostname: String? = nil,
        logger: Logger = .init(label: "codes.vapor.postgres"),
        on eventLoop: any EventLoop
    ) -> EventLoopFuture<PostgresConnection> {
        var tlsFuture: EventLoopFuture<PostgresConnection.Configuration.TLS>

        if let tlsConfiguration = tlsConfiguration {
            tlsFuture = eventLoop.makeSucceededVoidFuture().flatMapBlocking(onto: .global(qos: .default)) {
                try .require(.init(configuration: tlsConfiguration))
            }
        } else {
            tlsFuture = eventLoop.makeSucceededFuture(.disable)
        }

        return tlsFuture.flatMap { tls in
            var options = PostgresConnection.Configuration.Options()
            options.tlsServerName = serverHostname
            let configuration = PostgresConnection.InternalConfiguration(
                connection: .resolved(address: socketAddress),
                username: nil,
                password: nil,
                database: nil,
                tls: tls,
                options: options
            )

            let (future, _) = PostgresConnection.connect(
                connectionID: self.idGenerator.wrappingIncrementThenLoad(ordering: .relaxed),
                configuration: configuration,
                logger: logger,
                on: eventLoop
            )
            return future
        }.flatMapErrorThrowing { error in
            throw error.asAppropriatePostgresError
        }
    }

    @available(*, deprecated,
        message: "Use the new connect method that allows you to connect and authenticate in a single step",
        renamed: "connect(on:configuration:id:logger:)"
    )
    public func authenticate(
        username: String,
        database: String? = nil,
        password: String? = nil,
        logger: Logger = .init(label: "codes.vapor.postgres")
    ) -> EventLoopFuture<Void> {
        let authContext = AuthContext(
            username: username,
            password: password,
            database: database)
        let outgoing = PSQLOutgoingEvent.authenticate(authContext)
        self.channel.triggerUserOutboundEvent(outgoing, promise: nil)

        return self.channel.pipeline.handler(type: PSQLEventsHandler.self).flatMap { handler in
            handler.authenticateFuture
        }.flatMapErrorThrowing { error in
            throw error.asAppropriatePostgresError
        }
    }
}

// MARK: Async/Await Interface

extension PostgresConnection {

    /// Creates a new connection to a Postgres server.
    ///
    /// - Parameters:
    ///   - eventLoop: The `EventLoop` the connection shall be created on.
    ///   - configuration: A ``Configuration`` that shall be used for the connection.
    ///   - connectionID: An `Int` id, used for metadata logging
    ///   - logger: A logger to log background events into.
    /// - Returns: An established ``PostgresConnection`` that can be used to run queries.
    public static func connect(
        on eventLoop: any EventLoop = PostgresConnection.defaultEventLoopGroup.any(),
        configuration: PostgresConnection.Configuration,
        id connectionID: ID,
        logger: Logger
    ) async throws -> PostgresConnection {
        let (future, cancelHandler) = self.connect(
            connectionID: connectionID,
            configuration: .init(configuration),
            logger: logger,
            on: eventLoop
        )
        return try await withTaskCancellationHandler {
            try await future.get()
        } onCancel: {
            cancelHandler.cancel()
        }
    }

    /// Closes the connection to the server.
    public func close() async throws {
        try await self.close().get()
    }

    /// Closes the connection to the server, _after all queries_ that have been created on this connection have been run.
    public func closeGracefully() async throws {
        try await withTaskCancellationHandler { () async throws -> () in
            let promise = self.eventLoop.makePromise(of: Void.self)
            self.channel.triggerUserOutboundEvent(PSQLOutgoingEvent.gracefulShutdown, promise: promise)
            return try await promise.futureResult.get()
        } onCancel: {
            self.close()
        }
    }

    /// Run a query on the Postgres server the connection is connected to.
    ///
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    /// - Returns: A ``PostgresRowSequence`` containing the rows the server sent as the query result.
    ///            The sequence can be discarded.
    @discardableResult
    public func query(
        _ query: PostgresQuery,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line
    ) async throws -> PostgresRowSequence {
        try await self.startScopedQuery(query, logger: logger, file: file, line: line)
    }

    private func startListen(channel: String) async throws -> (id: Int, stream: PostgresNotificationSequence) {
        let id = self.internalListenID.loadThenWrappingIncrement(ordering: .relaxed)

        return try await withTaskCancellationHandler {
            try Task.checkCancellation()

            let stream = try await withCheckedThrowingContinuation { continuation in
                let listener = NotificationListener(
                    channel: channel,
                    id: id,
                    eventLoop: self.eventLoop,
                    checkedContinuation: continuation
                )

                let task = HandlerTask.startListening(listener)

                let promise = self.channel.eventLoop.makePromise(of: Void.self)
                promise.futureResult.whenFailure { error in
                    self.logger.debug("Channel error in listen()",
                        metadata: [.error: "\(error)"])
                    listener.failed(PSQLError(code: .listenFailed))
                }

                self.channel.write(task, promise: promise)
            }
            return (id: id, stream: stream)
        } onCancel: {
            let task = HandlerTask.cancelListening(channel, id)
            self.channel.write(task, promise: nil)
        }
    }

    /// Start listening for a channel.
    @available(*, deprecated,
        message: "Use the new listen method that takes a closure to handle notifications",
        renamed: "listen(on:consume:)"
    )
    public func listen(_ channel: String) async throws -> PostgresNotificationSequence {
        try await self.startListen(channel: channel).stream
    }

    /// Listen to a channel and run closure with ``PostgresNotificationSequence``.
    ///
    /// When the closure is exited the `UNLISTEN` command is automatically sent for the provided channel.
    ///
    /// - Parameters:
    ///   - channel: The channel to listen on.
    ///   - consume: Closure that is called with a ``PostgresNotificationSequence``.
    public func listen<Value>(on channel: String, consume: (PostgresNotificationSequence) async throws -> Value) async throws -> Value {
        let (id, stream) = try await self.startListen(channel: channel)
        defer {
            let task = HandlerTask.cancelListening(channel, id)
            self.channel.write(task, promise: nil)
        }
        return try await consume(stream)
    }

    /// Execute a prepared statement, taking care of the preparation when necessary.
    public func execute<Statement: PostgresPreparedStatement, Row>(
        _ preparedStatement: Statement,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line
    ) async throws -> AsyncThrowingMapSequence<PostgresRowSequence, Row> where Row == Statement.Row {
        let bindings = try preparedStatement.makeBindings()
        let promise = self.channel.eventLoop.makePromise(of: PSQLRowStream.self)
        let task = HandlerTask.executePreparedStatement(.init(
            name: Statement.name,
            sql: Statement.sql,
            bindings: bindings,
            bindingDataTypes: Statement.bindingDataTypes,
            logger: logger,
            promise: promise
        ))
        self.channel.write(task, promise: nil)
        do {
            return try await promise.futureResult
                .map { $0.asyncSequence() }
                .get()
                .map { try preparedStatement.decodeRow($0) }
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = .init(
                unsafeSQL: Statement.sql,
                binds: bindings
            )
            throw error // rethrow with more metadata
        }
    }

    /// Execute a prepared statement, taking care of the preparation when necessary.
    @_disfavoredOverload
    public func execute<Statement: PostgresPreparedStatement>(
        _ preparedStatement: Statement,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line
    ) async throws -> String where Statement.Row == () {
        let bindings = try preparedStatement.makeBindings()
        let promise = self.channel.eventLoop.makePromise(of: PSQLRowStream.self)
        let task = HandlerTask.executePreparedStatement(.init(
            name: Statement.name,
            sql: Statement.sql,
            bindings: bindings,
            bindingDataTypes: Statement.bindingDataTypes,
            logger: logger,
            promise: promise
        ))
        self.channel.write(task, promise: nil)
        do {
            return try await promise.futureResult
                .map { $0.commandTag }
                .get()
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = .init(
                unsafeSQL: Statement.sql,
                binds: bindings
            )
            throw error // rethrow with more metadata
        }
    }

    /// Puts the connection into an open transaction state, for the provided `closure`'s lifetime.
    ///
    /// The function starts a transaction by running a `BEGIN` query on the connection against the database. It then
    /// lends the connection to the user provided closure. The user can then modify the database as they wish. If the user
    /// provided closure returns successfully, the function will attempt to commit the changes by running a `COMMIT`
    /// query against the database. If the user provided closure throws an error, the function will attempt to rollback the
    /// changes made within the closure.
    ///
    /// - Parameters:
    ///   - logger: The `Logger` to log into for the transaction.
    ///   - file: The file the transaction was started in. Used for better error reporting.
    ///   - line: The line the transaction was started in. Used for better error reporting.
    ///   - isolation: The actor isolation to use for the transaction.
    ///   - process: The user provided code to modify the database. Use the provided connection to run queries.
    ///              The connection must stay in the transaction mode. Otherwise this method will throw!
    /// - Returns: The closure's return value.
    public func withTransaction<Result>(
        logger: Logger,
        file: String = #file,
        line: Int = #line,
        isolation: isolated (any Actor)? = #isolation,
        _ process: (PostgresConnection) async throws -> sending Result
    ) async throws -> sending Result {
        let span = self.tracing.startTransactionSpan()
        defer { span?.end() }

        // `withValue` doesn't return `sending` so the compiler marks this as an error, without `nonisolated(unsafe)`.
        // We can drop `nonisolated(unsafe)` once `withValue` returns `sending`, but until then we're safe since 
        // we don't keep `value` (the result from `process`) anywhere. We just have to be careful to continue doing so
        nonisolated(unsafe) let value = try await ServiceContext.$current.withValue(span?.context ?? ServiceContext.current) {
            do {
                try await self.query("BEGIN;", logger: logger, summary: "BEGIN") { _ in }
            } catch {
                let transactionError = PostgresTransactionError(file: file, line: line, beginError: error)
                self.tracing.recordError(transactionError, in: span)
                throw transactionError
            }

            var closureHasFinished: Bool = false
            do {
                let value = try await process(self)
                closureHasFinished = true
                try await self.query("COMMIT;", logger: logger, summary: "COMMIT") { _ in }
                return value
            } catch {
                var transactionError = PostgresTransactionError(file: file, line: line)
                if !closureHasFinished {
                    transactionError.closureError = error
                    do {
                        try await self.query("ROLLBACK;", logger: logger, summary: "ROLLBACK") { _ in }
                    } catch {
                        transactionError.rollbackError = error
                    }
                } else {
                    transactionError.commitError = error
                }

                self.tracing.recordError(transactionError, in: span)
                throw transactionError
            }
        }

        return value
    }
}

extension PostgresConnection {
    /// Run a query on the Postgres server the connection is connected to.
    /// 
    /// The result of the query can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
    ///
    /// A span is created for the query, lasting until `body` returns. See ``PostgresTracingConfiguration``.
    ///
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - summary: A low-cardinality summary of the query (e.g. `SELECT users`), used as the span's name and
    ///              recorded as `db.query.summary`. Must not contain values, such as an id.
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    ///   - body: The closure that's used to consume the query result.
    /// - Returns: The result of the `body` closure.
    @inlinable
    public func query<Result>(
        _ query: PostgresQuery,
        logger: Logger,
        summary: String? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (PostgresRowSequence) async throws -> Result
    ) async throws -> Result {
        try await self.withScopedRows(
            summary: summary,
            query: query,
            file: file,
            line: line,
            start: { try await self.startScopedQuery(query, logger: logger, file: file, line: line) },
            body
        )
    }

    /// Run a query on the Postgres server the connection is connected to and return the query's metadata
    /// alongside the `body` closure's result.
    ///
    /// The result of the query can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
    ///
    /// The metadata is derived from the command tag the server sends after the last row, so `body` must
    /// iterate the sequence to its end. If it returns early the query is cancelled and the method throws
    /// `PSQLError.rowSequenceNotFullyConsumed`.
    ///
    /// A span is created for the query, lasting until the metadata is received. See ``PostgresTracingConfiguration``.
    ///
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - summary: A low-cardinality summary of the query (e.g. `SELECT users`), used as the span's name and
    ///              recorded as `db.query.summary`. Must not contain values, such as an id.
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    ///   - body: The closure that's used to consume the query result. Must consume the sequence to its end.
    /// - Returns: The result of the `body` closure and the query metadata.
    @_disfavoredOverload
    @inlinable
    public func query<Result>(
        _ query: PostgresQuery,
        logger: Logger,
        summary: String? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (PostgresRowSequence) async throws -> Result
    ) async throws -> (result: Result, metadata: PostgresQueryMetadata) {
        try await self.withScopedRows(
            summary: summary,
            query: query,
            file: file,
            line: line,
            start: { try await self.startScopedQuery(query, logger: logger, file: file, line: line) }
        ) {
            let result = try await body($0)
            let metadata = try await self.consumedMetadata(of: $0, query: query, file: file, line: line)
            return (result, metadata)
        }
    }

    /// Runs `body` on the rows `start` produces, invalidates them once `body` returns and records the
    /// operation's span and duration, from before `start` until `body` returns.
    @usableFromInline
    func withScopedRows<Result>(
        summary: String?,
        query: PostgresQuery,
        file: String,
        line: Int,
        start: () async throws -> PostgresRowSequence,
        _ body: (PostgresRowSequence) async throws -> Result
    ) async throws -> Result {
        let span = self.tracing.startSpan(queryText: query.sql, summary: summary)
        defer { span?.end() }
        let startTime = self.metrics.startTiming()

        do {
            let rows = try await start()
            defer { rows.invalidate(file: file, line: line) }

            let result = try await body(rows)
            self.metrics.record(start: startTime, error: nil)
            self.tracing.recordReturnedRows(of: rows, in: span)
            return result
        } catch {
            self.metrics.record(start: startTime, error: error)
            self.tracing.recordError(error, in: span)
            throw error
        }
    }

    @usableFromInline
    func startScopedQuery(_ query: PostgresQuery, logger: Logger, file: String, line: Int) async throws -> PostgresRowSequence {
        do {
            guard query.allowsPipelining else {
                return try await self.queryStream(query, logger: logger).map { $0.asyncSequence() }.get()
            }
            try Task.checkCancellation()
            guard query.binds.count <= Int(UInt16.max) else {
                throw PSQLError(code: .tooManyParameters, query: query)
            }
            let promise = self.eventLoop.makePromise(of: PSQLRowStream.self)
            let request = self.submitQuery(query, logger: logger, promise: promise)
            return try await withTaskCancellationHandler {
                let rows = try await promise.futureResult.map { $0.asyncSequence() }.get()
                try Task.checkCancellation()
                return rows
            } onCancel: {
                self.channel.write(HandlerTask.cancelQuery(request), promise: nil)
            }
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = query
            throw error // rethrow with more metadata
        }
    }

    @usableFromInline
    func consumedMetadata(of rows: PostgresRowSequence, query: PostgresQuery, file: String, line: Int) async throws -> PostgresQueryMetadata {
        do {
            guard let consumedCommandTag = try await rows.stream.consumedCommandTag().get() else {
                throw PSQLError.rowSequenceNotFullyConsumed
            }
            guard let metadata = PostgresQueryMetadata(string: consumedCommandTag) else {
                throw PSQLError.invalidCommandTag(consumedCommandTag)
            }
            return metadata
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = query
            throw error // rethrow with more metadata
        }
    }

    /// Execute a prepared statement, taking care of the preparation when necessary.
    ///
    /// The result of the statement can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
    ///
    /// - Parameters:
    ///   - preparedStatement: The ``PostgresPreparedStatement`` to execute
    ///   - logger: The `Logger` to log into for the statement
    ///   - file: The file the statement was executed in. Used for better error reporting.
    ///   - line: The line the statement was executed in. Used for better error reporting.
    ///   - body: The closure that's used to consume the decoded rows.
    /// - Returns: The result of the `body` closure.
    @inlinable
    public func execute<Statement: PostgresPreparedStatement, Row, Result>(
        _ preparedStatement: Statement,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line,
        _ body: (AsyncThrowingMapSequence<PostgresRowSequence, Row>) async throws -> Result
    ) async throws -> Result where Row == Statement.Row {
        let query = try PostgresQuery(unsafeSQL: Statement.sql, binds: preparedStatement.makeBindings())
        return try await self.withScopedRows(
            summary: Statement.name,
            query: query,
            file: file,
            line: line,
            start: { try await self.startScopedExecute(Statement.self, query, logger: logger, file: file, line: line) }
        ) {
            try await body($0.map { try preparedStatement.decodeRow($0) })
        }
    }

    /// Execute a prepared statement, taking care of the preparation when necessary, and return the
    /// statement's metadata alongside the `body` closure's result.
    ///
    /// The result of the statement can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
    ///
    /// The metadata is derived from the command tag the server sends after the last row, so `body` must
    /// iterate the sequence to its end. If it returns early the statement is cancelled and the method throws
    /// `PSQLError.rowSequenceNotFullyConsumed`.
    ///
    /// - Parameters:
    ///   - preparedStatement: The ``PostgresPreparedStatement`` to execute
    ///   - logger: The `Logger` to log into for the statement
    ///   - file: The file the statement was executed in. Used for better error reporting.
    ///   - line: The line the statement was executed in. Used for better error reporting.
    ///   - body: The closure that's used to consume the decoded rows. Must consume the sequence to its end.
    /// - Returns: The result of the `body` closure and the statement metadata.
    @inlinable
    @_disfavoredOverload
    public func execute<Statement: PostgresPreparedStatement, Row, Result>(
        _ preparedStatement: Statement,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line,
        _ body: (AsyncThrowingMapSequence<PostgresRowSequence, Row>) async throws -> Result
    ) async throws -> (result: Result, metadata: PostgresQueryMetadata) where Row == Statement.Row {
        let query = try PostgresQuery(unsafeSQL: Statement.sql, binds: preparedStatement.makeBindings())
        return try await self.withScopedRows(
            summary: Statement.name,
            query: query,
            file: file,
            line: line,
            start: { try await self.startScopedExecute(Statement.self, query, logger: logger, file: file, line: line) }
        ) {
            let result = try await body($0.map { try preparedStatement.decodeRow($0) })
            let metadata = try await self.consumedMetadata(of: $0, query: query, file: file, line: line)
            return (result, metadata)
        }
    }

    @usableFromInline
    func startScopedExecute<Statement: PostgresPreparedStatement>(
        _ statement: Statement.Type,
        _ query: PostgresQuery,
        logger: Logger,
        file: String,
        line: Int
    ) async throws -> PostgresRowSequence {
        let promise = self.channel.eventLoop.makePromise(of: PSQLRowStream.self)
        let task = HandlerTask.executePreparedStatement(.init(
            name: Statement.name,
            sql: Statement.sql,
            bindings: query.binds,
            bindingDataTypes: Statement.bindingDataTypes,
            logger: logger,
            promise: promise
        ))
        self.channel.write(task, promise: nil)

        do {
            return try await promise.futureResult.map { $0.asyncSequence() }.get()
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = query
            throw error // rethrow with more metadata
        }
    }
}

// MARK: EventLoopFuture interface

extension PostgresConnection {

    /// Run a query on the Postgres server the connection is connected to and collect all rows.
    ///
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    /// - Returns: An EventLoopFuture, that allows access to the future ``PostgresQueryResult``.
    public func query(
        _ query: PostgresQuery,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line
    ) -> EventLoopFuture<PostgresQueryResult> {
        self.queryStream(query, logger: logger).flatMap { rowStream in
            rowStream.all().flatMapThrowing { rows -> PostgresQueryResult in
                guard let metadata = PostgresQueryMetadata(string: rowStream.commandTag) else {
                    throw PSQLError.invalidCommandTag(rowStream.commandTag)
                }
                return PostgresQueryResult(metadata: metadata, rows: rows)
            }
        }.enrichPSQLError(query: query, file: file, line: line)
    }

    /// Run a query on the Postgres server the connection is connected to and iterate the rows in a callback.
    ///
    /// - Note: This API does not support back-pressure. If you need back-pressure please use the query
    ///         API, that supports structured concurrency.
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    ///   - onRow: A closure that is invoked for every row.
    /// - Returns: An EventLoopFuture, that allows access to the future ``PostgresQueryMetadata``.
    @preconcurrency
    public func query(
        _ query: PostgresQuery,
        logger: Logger,
        file: String = #fileID,
        line: Int = #line,
        _ onRow: @escaping @Sendable (PostgresRow) throws -> ()
    ) -> EventLoopFuture<PostgresQueryMetadata> {
        self.queryStream(query, logger: logger).flatMap { rowStream in
            rowStream.onRow(onRow).flatMapThrowing { () -> PostgresQueryMetadata in
                guard let metadata = PostgresQueryMetadata(string: rowStream.commandTag) else {
                    throw PSQLError.invalidCommandTag(rowStream.commandTag)
                }
                return metadata
            }
        }.enrichPSQLError(query: query, file: file, line: line)
    }
}

// MARK: PostgresDatabase conformance

extension PostgresConnection: PostgresDatabase {
    public func send(
        _ request: any PostgresRequest,
        logger: Logger
    ) -> EventLoopFuture<Void> {
        guard let command = request as? PostgresCommands else {
            preconditionFailure("\(#function) requires an instance of PostgresCommands. This will be a compile-time error in the future.")
        }

        let resultFuture: EventLoopFuture<Void>

        switch command {
        case .query(let query, let onMetadata, let onRow):
            resultFuture = self.queryStream(query, logger: logger).flatMap { stream in
                return stream.onRow(onRow).map { _ in
                    onMetadata(PostgresQueryMetadata(string: stream.commandTag)!)
                }
            }

        case .queryAll(let query, let onResult):
            resultFuture = self.queryStream(query, logger: logger).flatMap { rows in
                return rows.all().map { allrows in
                    onResult(.init(metadata: PostgresQueryMetadata(string: rows.commandTag)!, rows: allrows))
                }
            }

        case .prepareQuery(let request):
            resultFuture = self.prepareStatement(request.query, with: request.name, logger: logger).map {
                request.prepared = PreparedQuery(underlying: $0, database: self)
            }

        case .executePreparedStatement(let preparedQuery, let binds, let onRow):
            var bindings = PostgresBindings(capacity: binds.count)
            binds.forEach { bindings.append($0) }

            let statement = PSQLExecuteStatement(
                name: preparedQuery.underlying.name,
                binds: bindings,
                rowDescription: preparedQuery.underlying.rowDescription
            )

            resultFuture = self.execute(statement, logger: logger).flatMap { rows in
                return rows.onRow(onRow)
            }
        }

        return resultFuture.flatMapErrorThrowing { error in
            throw error.asAppropriatePostgresError
        }
    }

    @preconcurrency
    public func withConnection<T>(_ closure: (PostgresConnection) -> EventLoopFuture<T>) -> EventLoopFuture<T> {
        closure(self)
    }
}

internal enum PostgresCommands: PostgresRequest {
    case query(PostgresQuery,
               onMetadata: @Sendable (PostgresQueryMetadata) -> () = { _ in },
               onRow: @Sendable (PostgresRow) throws -> ())
    case queryAll(PostgresQuery, onResult: @Sendable (PostgresQueryResult) -> ())
    case prepareQuery(request: PrepareQueryRequest)
    case executePreparedStatement(query: PreparedQuery, binds: [PostgresData], onRow: @Sendable (PostgresRow) throws -> ())

    func respond(to message: PostgresMessage) throws -> [PostgresMessage]? {
        fatalError("This function must not be called")
    }

    func start() throws -> [PostgresMessage] {
        fatalError("This function must not be called")
    }

    func log(to logger: Logger) {
        fatalError("This function must not be called")
    }
}

// MARK: Notifications

/// Context for receiving NotificationResponse messages on a connection, used for PostgreSQL's `LISTEN`/`NOTIFY` support.
public final class PostgresListenContext: Sendable {
    private let promise: EventLoopPromise<Void>

    var future: EventLoopFuture<Void> {
        self.promise.futureResult
    }

    init(promise: EventLoopPromise<Void>) {
        self.promise = promise
    }

    func cancel() {
        self.promise.succeed()
    }

    /// Detach this listener so it no longer receives notifications. Other listeners, including those for the same channel, are unaffected. `UNLISTEN` is not sent; you are responsible for issuing an `UNLISTEN` query yourself if it is appropriate for your application.
    public func stop() {
        self.promise.succeed()
    }
}

extension PostgresConnection {
    /// Add a handler for NotificationResponse messages on a certain channel. This is used in conjunction with PostgreSQL's `LISTEN`/`NOTIFY` support: to listen on a channel, you add a listener using this method to handle the NotificationResponse messages, then issue a `LISTEN` query to instruct PostgreSQL to begin sending NotificationResponse messages.
    @discardableResult
    @preconcurrency
    public func addListener(
        channel: String,
        handler notificationHandler: @Sendable @escaping (PostgresListenContext, PostgresMessage.NotificationResponse) -> Void
    ) -> PostgresListenContext {
        let listenContext = PostgresListenContext(promise: self.eventLoop.makePromise(of: Void.self))
        let id = self.internalListenID.loadThenWrappingIncrement(ordering: .relaxed)

        let listener = NotificationListener(
            channel: channel,
            id: id,
            eventLoop: self.eventLoop,
            context: listenContext,
            closure: notificationHandler
        )

        let task = HandlerTask.startListening(listener)
        self.channel.write(task, promise: nil)

        listenContext.future.whenComplete { _ in
            let task = HandlerTask.cancelListening(channel, id)
            self.channel.write(task, promise: nil)
        }

        return listenContext
    }
}

enum CloseTarget {
    case preparedStatement(String)
    case portal(String)
}

extension EventLoopFuture {
    func enrichPSQLError(query: PostgresQuery, file: String, line: Int) -> EventLoopFuture<Value> {
        return self.flatMapErrorThrowing { error in
            if var error = error as? PSQLError {
                error.file = file
                error.line = line
                error.query = query
                throw error
            } else {
                throw error
            }
        }
    }
}

extension PostgresConnection {
    /// Returns the default `EventLoopGroup` singleton, automatically selecting the best for the platform.
    ///
    /// This will select the concrete `EventLoopGroup` depending which platform this is running on.
    public static var defaultEventLoopGroup: any EventLoopGroup {
#if canImport(Network)
        if #available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *) {
            return NIOTSEventLoopGroup.singleton
        } else {
            return MultiThreadedEventLoopGroup.singleton
        }
#else
        return MultiThreadedEventLoopGroup.singleton
#endif
    }
}
