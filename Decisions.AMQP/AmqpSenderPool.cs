using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Amqp;
using Amqp.Framing;
using Amqp.Types;
using DecisionsFramework;

namespace Decisions.AmqpMessageQueue
{
    /// <summary>
    /// Keeps one open connection per AMQP queue definition (per Decisions server) for sending, with one sender
    /// link per target address. Sends reuse it, so a message doesn't cost a TCP/TLS handshake and a broker login.
    ///
    /// The connection is opened on the first send and stays open (the heartbeat keeps it alive). It is replaced when
    /// - the broker or network closed it (noticed on the next send, which reconnects),
    /// - the queue's effective connection settings or credentials changed (e.g. a rotated token),
    /// - the queue is restarted, shut down or deleted.
    /// </summary>
    internal static class AmqpSenderPool
    {
        private static readonly Log Log = new Log("AMQP");

        // Guards against a flow that sends to an endless number of different addresses through 'Address Override'.
        private const int MaxLinksPerConnection = 50;

        private static readonly ConcurrentDictionary<string, Entry> Entries = new ConcurrentDictionary<string, Entry>();

        /// <summary>
        /// Sends one message on the queue's shared sender connection and waits for the broker to accept it.
        /// <paramref name="createMessage"/> is called once per attempt, because a message object can't be sent twice.
        /// </summary>
        public static void Send(AmqpMessageQueue queue, string address, Func<Message> createMessage)
        {
            CheckCanSend(queue, address);

            Entry entry = Entries.GetOrAdd(GetKey(queue), _ => new Entry());
            TimeSpan timeout = TimeSpan.FromSeconds(Math.Max(1, AmqpConnectionHelper.GetConnectionSettings(queue).ConnectionTimeoutSeconds));

            for (int attempt = 1; ; attempt++)
            {
                SenderConnection connection = null;
                SenderLink link = null;
                try
                {
                    lock (entry.Sync)
                    {
                        connection = entry.GetConnection(queue);
                        link = connection.GetLink(queue, address, timeout);
                    }
                    link.Send(createMessage(), timeout);
                    return;
                }
                catch (Exception ex) when (attempt == 1 && !(ex is TimeoutException) && connection != null &&
                                           (connection.IsClosed || (link != null && link.IsClosed)))
                {
                    // The connection or link turned out to be dead (broker restart, network drop, idle cut by a
                    // firewall). Open a new one and try once more. A timeout or a message the broker rejected on a
                    // healthy link is not retried.
                    Log.Warn($"[AMQP] Sender connection for queue '{queue.DisplayName}' was lost " +
                             $"({AmqpConnectionHelper.DescribeException(ex).TrimEnd('.')}). Reconnecting and sending again.");
                    lock (entry.Sync)
                    {
                        if (connection.IsClosed)
                            entry.Discard(connection);
                        else
                            connection.RemoveLink(address, link);
                    }
                }
            }
        }

        /// <summary>
        /// Opens the queue's sender connection (if it isn't open) and attaches a sender to the address, without
        /// sending anything. Throws with the broker's reason if the login or the attach is refused.
        /// </summary>
        public static void Verify(AmqpMessageQueue queue, string address)
        {
            CheckCanSend(queue, address);
            Entry entry = Entries.GetOrAdd(GetKey(queue), _ => new Entry());
            TimeSpan timeout = TimeSpan.FromSeconds(Math.Max(1, AmqpConnectionHelper.GetConnectionSettings(queue).ConnectionTimeoutSeconds));
            lock (entry.Sync)
                entry.GetConnection(queue).GetLink(queue, address, timeout);
        }

        private static void CheckCanSend(AmqpMessageQueue queue, string address)
        {
            if (!queue.CanSend)
                throw new InvalidOperationException(
                    $"AMQP queue '{queue.DisplayName}' is set to '{AmqpOptions.USAGE_RECEIVE}'. Change 'Used For' on the queue to send with it.");
            if (string.IsNullOrWhiteSpace(address))
                throw new InvalidOperationException($"AMQP queue '{queue.DisplayName}' has no address to send to.");
        }

        /// <summary>Closes the queue's sender connection, if any. The next send opens a new one.</summary>
        public static void Close(AmqpMessageQueue queue)
        {
            if (queue == null || !Entries.TryGetValue(GetKey(queue), out Entry entry))
                return;
            lock (entry.Sync)
                entry.Discard(entry.Current);
        }

        private static string GetKey(AmqpMessageQueue queue)
            => string.IsNullOrEmpty(queue.Id) ? "name:" + queue.DisplayName : queue.Id;

        /// <summary>Changes when anything that the connection was opened with changes. Hashed, so no secret is kept in it.</summary>
        private static string GetFingerprint(AmqpMessageQueue queue)
        {
            IAmqpConnectionSettings connection = AmqpConnectionHelper.GetConnectionSettings(queue);
            IAmqpCredentialSettings credentials = AmqpConnectionHelper.GetCredentialSettings(queue);
            string raw = string.Join("\n",
                connection?.Server, connection?.GetEffectivePort(), connection?.UseTls, connection?.AllowUntrustedCertificates,
                connection?.VirtualHost, connection?.IdleTimeoutSeconds,
                credentials?.AuthenticationMethod, credentials?.Username, credentials?.Password, credentials?.CbsTokenType,
                credentials?.ClientCertificate, credentials?.ClientCertificatePassword,
                queue.ContainerIdOverride, queue.CbsAudience);
            return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
        }

        private sealed class Entry
        {
            public readonly object Sync = new object();
            public SenderConnection Current;

            /// <summary>The open connection, replaced first if it is closed or the queue's settings changed. Call under Sync.</summary>
            public SenderConnection GetConnection(AmqpMessageQueue queue)
            {
                string fingerprint = GetFingerprint(queue);
                if (Current != null && Current.IsClosed)
                {
                    Discard(Current);
                }
                else if (Current != null && Current.Fingerprint != fingerprint)
                {
                    Log.Info($"[AMQP] Connection settings or credentials of queue '{queue.DisplayName}' changed. Reopening its sender connection.");
                    Discard(Current);
                }

                if (Current == null)
                    Current = SenderConnection.Open(queue, fingerprint);
                return Current;
            }

            public void Discard(SenderConnection connection)
            {
                if (connection == null)
                    return;
                if (ReferenceEquals(Current, connection))
                    Current = null;
                connection.Close();
            }
        }

        private sealed class SenderConnection
        {
            private readonly Dictionary<string, SenderLink> links = new Dictionary<string, SenderLink>(StringComparer.Ordinal);
            private Connection connection;
            private Session session;
            private volatile bool closing;

            public string Fingerprint { get; private set; }

            public bool IsClosed => connection.IsClosed || session.IsClosed;

            public static SenderConnection Open(AmqpMessageQueue queue, string fingerprint)
            {
                string displayName = queue.DisplayName;
                var result = new SenderConnection { Fingerprint = fingerprint };
                result.connection = AmqpConnectionHelper.Connect(queue,
                    AmqpConnectionHelper.GetDefaultContainerId(queue, "send-" + Guid.NewGuid().ToString("N")));
                try
                {
                    result.connection.AddClosedCallback((sender, error) =>
                    {
                        if (!result.closing)
                            Log.Warn($"[AMQP] Sender connection for queue '{displayName}' closed: " +
                                     (error != null ? $"{error.Condition}: {error.Description}" : "closed by the broker") +
                                     ". It is reopened on the next send.");
                    });
                    result.session = new Session(result.connection);
                }
                catch
                {
                    result.closing = true;
                    AmqpConnectionHelper.SafeClose(result.connection);
                    throw;
                }
                Log.Info($"[AMQP] Opened sender connection for queue '{displayName}'");
                return result;
            }

            /// <summary>The sender link for the address, attached (and confirmed by the broker) on first use. Call under Entry.Sync.</summary>
            public SenderLink GetLink(AmqpMessageQueue queue, string address, TimeSpan timeout)
            {
                if (links.TryGetValue(address, out SenderLink link))
                {
                    if (!link.IsClosed)
                        return link;
                    links.Remove(address);
                }

                if (links.Count >= MaxLinksPerConnection)
                {
                    foreach (SenderLink old in links.Values)
                        AmqpConnectionHelper.SafeClose(old);
                    links.Clear();
                }

                link = Attach(queue, address, timeout);
                links[address] = link;
                return link;
            }

            public void RemoveLink(string address, SenderLink link)
            {
                if (link == null)
                    return;
                if (links.TryGetValue(address, out SenderLink current) && ReferenceEquals(current, link))
                    links.Remove(address);
                AmqpConnectionHelper.SafeClose(link);
            }

            private SenderLink Attach(AmqpMessageQueue queue, string address, TimeSpan timeout)
            {
                AmqpConnectionHelper.AuthorizeAddress(queue, session, address);

                Attach remoteAttach = null;
                Error linkError = null;
                // Not disposed: the closed callback can still fire long after this method returned.
                var attached = new ManualResetEventSlim(false);
                var closed = new ManualResetEventSlim(false);
                // Same address type as the receiver declares. Without it Artemis auto-creates an unknown address as a
                // topic (multicast), and accepts but drops messages sent to a topic without subscribers.
                var target = new Target { Address = address };
                if (queue.ShowAddressType && queue.AddressType == AmqpOptions.ADDRESS_QUEUE)
                    target.Capabilities = new[] { new Symbol("queue") };
                else if (queue.IsTopic)
                    target.Capabilities = new[] { new Symbol("topic") };

                var link = new SenderLink(session, "decisions-sender-" + Guid.NewGuid().ToString("N"), target,
                    (l, attach) =>
                    {
                        remoteAttach = attach;
                        attached.Set();
                    });
                link.AddClosedCallback((sender, error) =>
                {
                    linkError = error;
                    closed.Set();
                });

                WaitHandle.WaitAny(new[] { attached.WaitHandle, closed.WaitHandle }, timeout);

                if (remoteAttach == null || remoteAttach.Target == null)
                {
                    // A refusing broker answers with an attach without target, immediately followed by a detach with the reason.
                    closed.Wait(TimeSpan.FromSeconds(2));
                    string reason = linkError != null ? $"{linkError.Condition}: {linkError.Description}" : "no response from the broker";
                    AmqpConnectionHelper.SafeClose(link);
                    throw new InvalidOperationException($"The broker refused to send to address '{address}' ({reason}).");
                }
                return link;
            }

            public void Close()
            {
                closing = true;
                foreach (SenderLink link in links.Values)
                    AmqpConnectionHelper.SafeClose(link);
                links.Clear();
                AmqpConnectionHelper.SafeClose(session);
                AmqpConnectionHelper.SafeClose(connection);
            }
        }
    }
}
