import NIOCore
import NIOSSL
import Atomics
import Logging
import ServiceLifecycle
import _ConnectionPoolModule
import Metrics

/// A Postgres client that is backed by an underlying connection pool. Use ``Configuration`` to change the client's
/// behavior.
///
/// ## Creating a client
///
/// You create a ``PostgresClient`` by first creating a ``PostgresClient/Configuration`` struct that you can
/// use to modify the client's behavior.
///
/// @Snippet(path: "postgres-nio/Snippets/PostgresClient", slice: "configuration")
///
/// Now you can create a client with your configuration object:
///
/// @Snippet(path: "postgres-nio/Snippets/PostgresClient", slice: "makeClient")
///
/// ## Running a client
///
/// ``PostgresClient`` relies on structured concurrency. Because of this it needs a task in which it can schedule all the
/// background work that it needs to do in order to manage connections on the user's behalf. For this reason, developers
/// must provide a task to the client by scheduling the client's run method in a long running task:
///
/// @Snippet(path: "postgres-nio/Snippets/PostgresClient", slice: "run")
///
/// ``PostgresClient`` cannot lease connections if its ``run()`` method isn't active. Cancelling the ``run()`` method
/// is equivalent to closing the client. Once a client's ``run()`` method has been cancelled, executing queries or prepared
/// statements will fail.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
public final class PostgresClient: Sendable, ServiceLifecycle.Service {
    public struct Configuration: Sendable {
        public struct TLS: Sendable {
            enum Base {
                case disable
                case prefer(NIOSSL.TLSConfiguration)
                case require(NIOSSL.TLSConfiguration)
            }

            var base: Base

            private init(_ base: Base) {
                self.base = base
            }

            /// Do not try to create a TLS connection to the server.
            public static let disable: Self = Self.init(.disable)

            /// Try to create a TLS connection to the server. If the server supports TLS, create a TLS connection.
            /// If the server does not support TLS, create an insecure connection.
            public static func prefer(_ sslContext: NIOSSL.TLSConfiguration) -> Self {
                self.init(.prefer(sslContext))
            }

            /// Try to create a TLS connection to the server. If the server supports TLS, create a TLS connection.
            /// If the server does not support TLS, fail the connection creation.
            public static func require(_ sslContext: NIOSSL.TLSConfiguration) -> Self {
                self.init(.require(sslContext))
            }
        }

        // MARK: Client options

        /// Describes general client behavior options. Those settings are considered advanced options.
        public struct Options: Sendable {
            /// A keep-alive behavior for Postgres connections. The ``frequency`` defines after which time an idle
            /// connection shall run a keep-alive ``query``.
            public struct KeepAliveBehavior: Sendable {
                /// The amount of time that shall pass before an idle connection runs a keep-alive ``query``.
                public var frequency: Duration

                /// The ``query`` that is run on an idle connection after it has been idle for ``frequency``.
                public var query: PostgresQuery

                /// Create a new `KeepAliveBehavior`.
                /// - Parameters:
                ///   - frequency: The amount of time that shall pass before an idle connection runs a keep-alive `query`.
                ///                Defaults to `30` seconds.
                ///   - query: The `query` that is run on an idle connection after it has been idle for `frequency`.
                ///            Defaults to `SELECT 1;`.
                public init(frequency: Duration = .seconds(30), query: PostgresQuery = "SELECT 1;") {
                    self.frequency = frequency
                    self.query = query
                }
            }

            /// A timeout for creating a TCP/Unix domain socket connection. Defaults to `10` seconds.
            public var connectTimeout: Duration = .seconds(10)

            /// The server name to use for certificate validation and SNI (Server Name Indication) when TLS is enabled.
            /// Defaults to none (but see below).
            ///
            /// > When set to `nil`:
            /// If the connection is made to a server over TCP using
            /// ``PostgresConnection/Configuration/init(host:port:username:password:database:tls:)``, the given `host`
            /// is used, unless it was an IP address string. If it _was_ an IP, or the connection is made by any other
            /// method, SNI is disabled.
            public var tlsServerName: String? = nil

            /// Whether the connection is required to provide backend key data (internal Postgres stuff).
            ///
            /// This property is provided for compatibility with Amazon RDS Proxy, which requires it to be `false`.
            /// If you are not using Amazon RDS Proxy, you should leave this set to `true` (the default).
            public var requireBackendKeyData: Bool = true

            /// Maximum number of independent queries in flight on a single leased connection (1...8).
            /// Defaults to 1. Use ``PostgresQuery/pipelined()`` inside a shared connection lease.
            public var maximumPipelineDepth: Int = 1 {
                didSet { precondition((1...8).contains(self.maximumPipelineDepth)) }
            }

            /// Additional parameters to send to the server on startup. The name value pairs are added to the initial
            /// startup message that the client sends to the server.
            public var additionalStartupParameters: [(String, String)] = []

            /// The minimum number of connections that the client shall keep open at any time, even if there is no
            /// demand. Defaults to `0`.
            ///
            /// If the open connection count becomes less than ``minimumConnections`` new connections
            /// are created immediately. Must be greater or equal to zero and less than ``maximumConnections``.
            ///
            /// Idle connections are kept alive using the ``keepAliveBehavior``.
            public var minimumConnections: Int = 0

            /// The maximum number of connections that the client may open to the server at any time. Must be greater
            /// than ``minimumConnections``. Defaults to `20` connections.
            ///
            /// Connections that are created in response to demand are kept alive for the ``connectionIdleTimeout``
            /// before they are dropped.
            public var maximumConnections: Int = 20

            /// The maximum amount of time that a connection that is not part of the ``minimumConnections`` is kept
            /// open without being leased. Defaults to `60` seconds.
            public var connectionIdleTimeout: Duration = .seconds(60)

            /// The ``KeepAliveBehavior-swift.struct`` to ensure that the underlying tcp-connection is still active
            /// for idle connections. `Nil` means that the client shall not run keep alive queries to the server. Defaults to a
            /// keep alive query of `SELECT 1;` every `30` seconds.
            public var keepAliveBehavior: KeepAliveBehavior? = KeepAliveBehavior()

            /// The maximum amount of time a connection is kept open, measured from when it was established.
            /// `nil` means connections are never closed because of their age. Defaults to `nil`.
            ///
            /// Once a connection reaches its lifetime, it is closed immediately if it is idle. If it is currently
            /// leased, it no longer accepts new leases and is closed once it has been released. In-flight queries
            /// are never interrupted. To avoid closing many connections at once, each connection's lifetime is
            /// reduced by a random amount of up to 2.5%.
            public var maximumConnectionLifetime: Duration? = nil

            /// Tracing configuration.
            public var tracing: PostgresTracingConfiguration = PostgresTracingConfiguration()

            /// Create an options structure with default values.
            ///
            /// Most users should not need to adjust the defaults.
            public init() {}
        }

        // MARK: - Accessors

        /// The hostname to connect to for TCP configurations.
        ///
        /// Always `nil` for other configurations.
        public var host: String? {
            if case let .connectTCP(host, _) = self.endpointInfo { return host }
            else { return nil }
        }

        /// The port to connect to for TCP configurations.
        ///
        /// Always `nil` for other configurations.
        public var port: Int? {
            if case let .connectTCP(_, port) = self.endpointInfo { return port }
            else { return nil }
        }

        /// The socket path to connect to for Unix domain socket connections.
        ///
        /// Always `nil` for other configurations.
        public var unixSocketPath: String? {
            if case let .bindUnixDomainSocket(path) = self.endpointInfo { return path }
            else { return nil }
        }

        /// The TLS mode to use for the connection. Valid for all configurations.
        ///
        /// See ``TLS-swift.struct``.
        public var tls: TLS = .prefer(.makeClientConfiguration())

        /// Options for handling the communication channel. Most users don't need to change these.
        ///
        /// See ``Options-swift.struct``.
        public var options: Options = .init()

        /// The username to connect with.
        public var username: String

        /// The password, if any, for the user specified by ``username``.
        ///
        /// - Warning: `nil` means "no password provided", whereas `""` (the empty string) is a password of zero
        ///   length; these are not the same thing.
        public var password: String?

        /// The name of the database to open.
        ///
        /// - Note: If set to `nil` or an empty string, the provided ``username`` is used.
        public var database: String?

        // MARK: - Initializers

        /// Create a configuration for connecting to a server with a hostname and optional port.
        ///
        /// This specifies a TCP connection. If you're unsure which kind of connection you want, you almost
        /// definitely want this one.
        ///
        /// - Parameters:
        ///   - host: The hostname to connect to.
        ///   - port: The TCP port to connect to (defaults to 5432).
        ///   - username: The username to authenticate with.
        ///   - password: The password to authenticate with.
        ///   - database: The database to open. If `nil`, the client connects to the server's default database.
        ///   - tls: The TLS mode to use.
        public init(host: String, port: Int = 5432, username: String, password: String?, database: String?, tls: TLS) {
            self.init(endpointInfo: .connectTCP(host: host, port: port), tls: tls, username: username, password: password, database: database)
        }

        /// Create a configuration for connecting to a server through a UNIX domain socket.
        ///
        /// - Parameters:
        ///   - unixSocketPath: The filesystem path of the socket to connect to.
        ///   - username: The username to authenticate with.
        ///   - password: The password to authenticate with.
        ///   - database: The database to open. If `nil`, the client connects to the server's default database.
        public init(unixSocketPath: String, username: String, password: String?, database: String?) {
            self.init(endpointInfo: .bindUnixDomainSocket(path: unixSocketPath), tls: .disable, username: username, password: password, database: database)
        }

        // MARK: - Implementation details

        enum EndpointInfo {
            case bindUnixDomainSocket(path: String)
            case connectTCP(host: String, port: Int)
        }

        var endpointInfo: EndpointInfo

        init(endpointInfo: EndpointInfo, tls: TLS, username: String, password: String?, database: String?) {
            self.endpointInfo = endpointInfo
            self.tls = tls
            self.username = username
            self.password = password
            self.database = database
        }
    }

    typealias Pool = ConnectionPool<
        PostgresConnection,
        PostgresConnection.ID,
        ConnectionIDGenerator,
        ConnectionRequest<PostgresConnection>,
        ConnectionRequest.ID,
        PostgresKeepAliveBehavor,
        PostgresClientMetrics,
        ContinuousClock
    >

    let pool: Pool
    let factory: ConnectionFactory
    let runningAtomic = ManagedAtomic(false)
    let backgroundLogger: Logger
    let metrics: PostgresClientMetrics

    /// Creates a new ``PostgresClient``, that does not log any background information.
    ///
    /// > Warning:
    /// The client can only lease connections if the user is running the client's ``run()`` method in a long running task.
    ///
    /// - Parameters:
    ///   - configuration: The client's configuration. See ``Configuration`` for details.
    ///   - eventLoopGroup: The underlying NIO `EventLoopGroup`. Defaults to ``defaultEventLoopGroup``.
    public convenience init(
        configuration: Configuration,
        eventLoopGroup: any EventLoopGroup = PostgresClient.defaultEventLoopGroup
    ) {
        self.init(configuration: configuration, eventLoopGroup: eventLoopGroup, backgroundLogger: Self.loggingDisabled)
    }

    /// Creates a new ``PostgresClient``. Don't forget to ``run()`` the client in a long-running task.
    ///
    /// - Parameters:
    ///   - configuration: The client's configuration. See ``Configuration`` for details.
    ///   - eventLoopGroup: The underlying NIO `EventLoopGroup`. Defaults to ``defaultEventLoopGroup``.
    ///   - backgroundLogger: A `swift-log` `Logger` to log background messages to. A copy of this logger is also
    ///                       forwarded to the created connections as a background logger.
    public init(
        configuration: Configuration,
        eventLoopGroup: any EventLoopGroup = PostgresClient.defaultEventLoopGroup,
        backgroundLogger: Logger
    ) {
        let factory = ConnectionFactory(config: configuration, eventLoopGroup: eventLoopGroup, logger: backgroundLogger)
        let metrics = PostgresClientMetrics(
            logger: backgroundLogger,
            factory: MetricsSystem.factory,
            minimumConnections: configuration.options.minimumConnections,
            maximumConnections: configuration.options.maximumConnections
        )
        self.factory = factory
        self.backgroundLogger = backgroundLogger
        self.metrics = metrics

        self.pool = ConnectionPool(
            configuration: .init(configuration),
            idGenerator: ConnectionIDGenerator(),
            requestType: ConnectionRequest<PostgresConnection>.self,
            keepAliveBehavior: .init(configuration.options.keepAliveBehavior, logger: backgroundLogger),
            observabilityDelegate: metrics,
            clock: ContinuousClock()
        ) { (connectionID, pool) in
            let start = ContinuousClock.now
            let connection = try await factory.makeConnection(connectionID, pool: pool)
            metrics.poolInstruments?.createTime.record(duration: .now - start)

            return ConnectionAndMetadata(connection: connection, maximalStreamsOnConnection: 1)
        }
    }
    
    /// Lease a connection for the provided `closure`'s lifetime.
    ///
    /// - Parameter closure: A closure that uses the passed `PostgresConnection`. The closure **must not** capture
    ///                      the provided `PostgresConnection`.
    /// - Returns: The closure's return value.
    @_disfavoredOverload
    public func withConnection<Result>(_ closure: (PostgresConnection) async throws -> Result) async throws -> Result {
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await closure(lease.connection)
    }

    /// Lease a connection for the provided `closure`'s lifetime.
    ///
    /// - Parameters:
    ///   - isolation: The actor isolation to use for the connection lease.
    ///   - closure: A closure that uses the passed `PostgresConnection`. The closure **must not** capture
    ///              the provided `PostgresConnection`.
    /// - Returns: The closure's return value.
    public func withConnection<Result>(
        isolation: isolated (any Actor)? = #isolation,
        _ closure: (PostgresConnection) async throws -> sending Result
    ) async throws -> sending Result {
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await closure(lease.connection)
    }

    /// Lease a connection, which is in an open transaction state, for the provided `closure`'s lifetime.
    ///
    /// The function leases a connection from the underlying connection pool and starts a transaction by running a `BEGIN`
    /// query on the leased connection against the database. It then lends the connection to the user provided closure.
    /// The user can then modify the database as they wish. If the user provided closure returns successfully, the function
    /// will attempt to commit the changes by running a `COMMIT` query against the database. If the user provided closure
    /// throws an error, the function will attempt to rollback the changes made within the closure.
    ///
    /// - Parameters:
    ///   - logger: The `Logger` to log into for the transaction.
    ///   - file: The file the transaction was started in. Used for better error reporting.
    ///   - line: The line the transaction was started in. Used for better error reporting.
    ///   - isolation: The actor isolation to use for the transaction.
    ///   - closure: The user provided code to modify the database. Use the provided connection to run queries.
    ///              The connection must stay in the transaction mode. Otherwise this method will throw!
    /// - Returns: The closure's return value.
    public func withTransaction<Result>(
        logger: Logger,
        file: String = #file,
        line: Int = #line,
        isolation: isolated (any Actor)? = #isolation,
        _ closure: (PostgresConnection) async throws -> sending Result
    ) async throws -> sending Result {
        // for 6.0 to compile we need to explicitly forward the isolation.
        try await self.withConnection(isolation: isolation) { connection in
            try await connection.withTransaction(logger: logger, file: file, line: line, isolation: isolation, closure)
        }
    }

    /// Run a query on the Postgres server the client is connected to.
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
        logger: Logger? = nil,
        file: String = #fileID,
        line: Int = #line
    ) async throws -> PostgresRowSequence {
        let logger = logger ?? Self.loggingDisabled
        do {
            guard query.binds.count <= Int(UInt16.max) else {
                throw PSQLError(code: .tooManyParameters, query: query, file: file, line: line)
            }

            let lease = try await self.leaseConnection()
            let connection = lease.connection

            var logger = logger
            logger[postgresMetadataKey: .connectionID] = "\(connection.id)"

            let promise = connection.channel.eventLoop.makePromise(of: PSQLRowStream.self)
            let context = ExtendedQueryContext(
                query: query,
                logger: logger,
                promise: promise
            )

            connection.channel.write(HandlerTask.extendedQuery(context), promise: nil)

            promise.futureResult.whenFailure { _ in
                lease.release()
            }

            return try await promise.futureResult.map {
                $0.asyncSequence(onFinish: {
                    lease.release()
                })
            }.get()
        } catch var error as PSQLError {
            error.file = file
            error.line = line
            error.query = query
            throw error // rethrow with more metadata
        }
    }

    /// Run a query on the Postgres server the client is connected to.
    /// 
    /// The result of the query can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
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
        logger: Logger? = nil,
        summary: String? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (PostgresRowSequence) async throws -> Result
    ) async throws -> Result {
        let logger = logger ?? Self.loggingDisabled
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await lease.connection.query(query, logger: logger, summary: summary, file: file, line: line, body)
    }

    /// Run a query on the Postgres server the client is connected to.
    /// 
    /// The result of the query can only be consumed inside of the `body` closure. Attempting to
    /// consume the stream outside of the closure is a programmer error, and will trigger a precondition failure.
    ///
    /// - Parameters:
    ///   - query: The ``PostgresQuery`` to run
    ///   - logger: The `Logger` to log into for the query
    ///   - summary: A low-cardinality summary of the query (e.g. `SELECT users`), used as the span's name and
    ///              recorded as `db.query.summary`. Must not contain values, such as an id.
    ///   - file: The file the query was started in. Used for better error reporting.
    ///   - line: The line the query was started in. Used for better error reporting.
    ///   - body: The closure that's used to consume the query result.
    /// - Returns: The result of the `body` closure and the query metadata.
    @_disfavoredOverload
    @inlinable
    public func query<Result>(
        _ query: PostgresQuery,
        logger: Logger? = nil,
        summary: String? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (PostgresRowSequence) async throws -> Result
    ) async throws -> (result: Result, metadata: PostgresQueryMetadata) {
        let logger = logger ?? Self.loggingDisabled
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await lease.connection.query(query, logger: logger, summary: summary, file: file, line: line, body)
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
        logger: Logger? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (AsyncThrowingMapSequence<PostgresRowSequence, Row>) async throws -> Result
    ) async throws -> Result where Row == Statement.Row {
        let logger = logger ?? Self.loggingDisabled
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await lease.connection.execute(preparedStatement, logger: logger, file: file, line: line, body)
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
        logger: Logger? = nil,
        file: String = #fileID,
        line: Int = #line,
        _ body: (AsyncThrowingMapSequence<PostgresRowSequence, Row>) async throws -> Result
    ) async throws -> (result: Result, metadata: PostgresQueryMetadata) where Row == Statement.Row {
        let logger = logger ?? Self.loggingDisabled
        let lease = try await self.leaseConnection()

        defer { lease.release() }

        return try await lease.connection.execute(preparedStatement, logger: logger, file: file, line: line, body)
    }

    /// Execute a prepared statement, taking care of the preparation when necessary.
    public func execute<Statement: PostgresPreparedStatement, Row>(
        _ preparedStatement: Statement,
        logger: Logger? = nil,
        file: String = #fileID,
        line: Int = #line
    ) async throws -> AsyncThrowingMapSequence<PostgresRowSequence, Row> where Row == Statement.Row {
        let bindings = try preparedStatement.makeBindings()
        let logger = logger ?? Self.loggingDisabled

        do {
            let lease = try await self.leaseConnection()
            let connection = lease.connection

            let promise = connection.channel.eventLoop.makePromise(of: PSQLRowStream.self)
            let task = HandlerTask.executePreparedStatement(.init(
                name: Statement.name,
                sql: Statement.sql,
                bindings: bindings,
                bindingDataTypes: Statement.bindingDataTypes,
                logger: logger,
                promise: promise
            ))
            connection.channel.write(task, promise: nil)

            promise.futureResult.whenFailure { _ in
                lease.release()
            }

            return try await promise.futureResult
                .map { $0.asyncSequence(onFinish: { lease.release() }) }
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

    /// The structured root task for the client's background work.
    ///
    /// > Warning:
    /// Users must call this function in order to allow the client to process any background work. Executing queries,
    /// prepared statements or leasing connections will hang until the developer executes the client's ``run()``
    /// method.
    ///
    /// Cancelling the task that executes the ``run()`` method is equivalent to closing the client. Once the task
    /// has been cancelled the client is not able to process any new queries or prepared statements.
    /// 
    /// Graceful shutdown is different to cancellation. If the client is gracefully shut down, work continues as
    /// before until the request queue is drained and work is completed. New incoming requests will be rejected.
    ///
    /// @Snippet(path: "postgres-nio/Snippets/PostgresClient", slice: "run")
    ///
    /// > Note:
    /// ``PostgresClient`` implements [ServiceLifecycle](https://github.com/swift-server/swift-service-lifecycle)'s `Service` protocol. Because of this
    /// ``PostgresClient`` can be passed to a `ServiceGroup` for easier lifecycle management.
    public func run() async {
        let atomicOp = self.runningAtomic.compareExchange(expected: false, desired: true, ordering: .relaxed)
        precondition(!atomicOp.original, "PostgresClient.run() should just be called once!")

        await withGracefulShutdownHandler {
            await self.pool.run()
        } onGracefulShutdown: {
            self.pool.triggerGracefulShutdown()
        }
    }

    // MARK: - Private Methods -

    @usableFromInline
    func leaseConnection() async throws -> ConnectionLease<PostgresConnection> {
        if !self.runningAtomic.load(ordering: .relaxed) {
            self.backgroundLogger.warning("Trying to lease connection from `PostgresClient`, but `PostgresClient.run()` hasn't been called yet.")
        }
        guard let instruments = self.metrics.poolInstruments else {
            return try await self.pool.leaseConnection()
        }

        let start = ContinuousClock.now
        let lease = try await self.pool.leaseConnection()
        let leasedAt = ContinuousClock.now
        instruments.waitTime.record(duration: leasedAt - start)

        return ConnectionLease(connection: lease.connection) { _ in
            instruments.useTime.record(duration: .now - leasedAt)
            lease.release()
        }
    }

    /// Returns the default `EventLoopGroup` singleton, automatically selecting the best for the platform.
    ///
    /// This will select the concrete `EventLoopGroup` depending which platform this is running on.
    public static var defaultEventLoopGroup: any EventLoopGroup {
        PostgresConnection.defaultEventLoopGroup
    }

    @usableFromInline
    static let loggingDisabled = Logger(label: "Postgres-do-not-log", factory: { _ in SwiftLogNoOpLogHandler() })
}

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
struct PostgresKeepAliveBehavor: ConnectionKeepAliveBehavior {
    let behavior: PostgresClient.Configuration.Options.KeepAliveBehavior?
    let logger: Logger

    init(_ behavior: PostgresClient.Configuration.Options.KeepAliveBehavior?, logger: Logger) {
        self.behavior = behavior
        self.logger = logger
    }

    var keepAliveFrequency: Duration? {
        self.behavior?.frequency
    }

    func runKeepAlive(for connection: PostgresConnection) async throws {
        try await connection.query(self.behavior!.query, logger: self.logger).map { _ in }.get()
    }
}

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
extension ConnectionPoolConfiguration {
    init(_ config: PostgresClient.Configuration) {
        self = ConnectionPoolConfiguration()
        self.minimumConnectionCount = config.options.minimumConnections
        self.maximumConnectionSoftLimit = config.options.maximumConnections
        self.maximumConnectionHardLimit = config.options.maximumConnections
        self.idleTimeout = config.options.connectionIdleTimeout
        self.maximumConnectionLifetime = config.options.maximumConnectionLifetime
    }
}

extension PostgresConnection: PooledConnection {
    public func close() {
        self.channel.close(mode: .all, promise: nil)
    }

    public func onClose(_ closure: @escaping @Sendable ((any Error)?) -> ()) {
        self.closeFuture.whenComplete { _ in closure(nil) }
    }
}

extension ConnectionPoolError {
    func mapToPSQLError(lastConnectError: (any Error)?) -> any Error {
        var psqlError: PSQLError
        switch self {
        case .poolShutdown:
            psqlError = PSQLError.poolClosed
            psqlError.underlying = self

        case .requestCancelled:
            psqlError = PSQLError.queryCancelled
            psqlError.underlying = self

        default:
            return self
        }
        return psqlError
    }
}
