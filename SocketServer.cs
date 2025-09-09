using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace tm.socket.connection
{
    public class SocketServer
    {
        private TcpListener _listener;
        private ConcurrentDictionary<string, ClientInfo> _clients;
        private CancellationTokenSource _cancellationTokenSource;
        private bool _isRunning;

        public event EventHandler<ClientEventArgs> ClientConnected;
        public event EventHandler<ClientEventArgs> ClientDisconnected;
        public event EventHandler<MessageEventArgs> MessageReceived;
        public event EventHandler<ClientEventArgs> ClientNameChanged;
        public event EventHandler<NameValidationEventArgs> NameChangeAttempted;

        public SocketServer()
        {
            _clients = new ConcurrentDictionary<string, ClientInfo>();
        }

        public async Task StartAsync(int port)
        {
            if (_isRunning) return;

            _listener = new TcpListener(IPAddress.Any, port);
            _cancellationTokenSource = new CancellationTokenSource();
            _isRunning = true;

            _listener.Start();

            _ = Task.Run(async () => await AcceptClientsAsync(_cancellationTokenSource.Token));
        }

        public void Stop()
        {
            if (!_isRunning) return;

            _isRunning = false;
            _cancellationTokenSource?.Cancel();
            _listener?.Stop();

            foreach (var clientInfo in _clients.Values)
            {
                clientInfo?.TcpClient?.Close();
            }
            _clients.Clear();
        }

        private async Task AcceptClientsAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested && _isRunning)
            {
                try
                {
                    var tcpClient = await _listener.AcceptTcpClientAsync();
                    var clientId = Guid.NewGuid().ToString();
                    var baseName = $"Client_{clientId.Substring(0, 8)}";
                    var uniqueName = GenerateUniqueName(baseName);

                    var clientInfo = new ClientInfo
                    {
                        ClientId = clientId,
                        ClientName = uniqueName,
                        TcpClient = tcpClient,
                        ConnectedAt = DateTime.Now
                    };

                    _clients.TryAdd(clientId, clientInfo);

                    ClientConnected?.Invoke(this, new ClientEventArgs
                    {
                        ClientId = clientId,
                        ClientName = clientInfo.ClientName
                    });

                    _ = Task.Run(async () => await HandleClientAsync(clientInfo, cancellationToken));
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error accepting client: {ex.Message}");
                }
            }
        }

        private async Task HandleClientAsync(ClientInfo clientInfo, CancellationToken cancellationToken)
        {
            var buffer = new byte[1024];
            var stream = clientInfo.TcpClient.GetStream();

            try
            {
                while (!cancellationToken.IsCancellationRequested && clientInfo.TcpClient.Connected)
                {
                    var bytesRead = await stream.ReadAsync(buffer, 0, buffer.Length, cancellationToken);

                    if (bytesRead == 0)
                    {
                        break;
                    }

                    var message = Encoding.UTF8.GetString(buffer, 0, bytesRead);

                    if (message.StartsWith("/setname "))
                    {
                        var requestedName = message.Substring(9).Trim();
                        await HandleNameChangeRequest(clientInfo, requestedName);
                    }
                    else
                    {
                        MessageReceived?.Invoke(this, new MessageEventArgs
                        {
                            Message = message,
                            FromClientId = clientInfo.ClientId,
                            FromClientName = clientInfo.ClientName
                        });
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error handling client {clientInfo.ClientName} ({clientInfo.ClientId}): {ex.Message}");
            }
            finally
            {
                _clients.TryRemove(clientInfo.ClientId, out _);
                clientInfo.TcpClient?.Close();
                ClientDisconnected?.Invoke(this, new ClientEventArgs
                {
                    ClientId = clientInfo.ClientId,
                    ClientName = clientInfo.ClientName
                });
            }
        }

        private async Task HandleNameChangeRequest(ClientInfo clientInfo, string requestedName)
        {
            var validation = ValidateClientName(requestedName, clientInfo.ClientId);

            var nameAttemptArgs = new NameValidationEventArgs
            {
                ClientId = clientInfo.ClientId,
                RequestedName = requestedName,
                OldName = clientInfo.ClientName,
                IsAllowed = validation.IsValid,
                Reason = validation.ErrorMessage
            };
            NameChangeAttempted?.Invoke(this, nameAttemptArgs);

            if (validation.IsValid)
            {
                var oldName = clientInfo.ClientName;
                clientInfo.ClientName = requestedName;

                await SendToClientAsync(clientInfo.ClientId, $"/namechanged {requestedName}");

                // Notify other components
                ClientNameChanged?.Invoke(this, new ClientEventArgs
                {
                    ClientId = clientInfo.ClientId,
                    ClientName = requestedName,
                    Message = $"Name changed from '{oldName}' to '{requestedName}'",
                    Success = true
                });
            }
            else
            {
                // Send error response to client
                await SendToClientAsync(clientInfo.ClientId, $"/nameerror {validation.ErrorMessage}");

                // Notify about failed attempt
                ClientNameChanged?.Invoke(this, new ClientEventArgs
                {
                    ClientId = clientInfo.ClientId,
                    ClientName = clientInfo.ClientName,
                    Message = $"Name change to '{requestedName}' failed: {validation.ErrorMessage}",
                    Success = false,
                    ErrorMessage = validation.ErrorMessage
                });
            }
        }

        private (bool IsValid, string ErrorMessage) ValidateClientName(string name, string excludeClientId = null)
        {
            // Check if name is empty or null
            if (string.IsNullOrWhiteSpace(name))
            {
                return (false, "Name cannot be empty");
            }

            // Check length
            if (name.Length > 50)
            {
                return (false, "Name too long (max 50 characters)");
            }

            if (name.Length < 2)
            {
                return (false, "Name too short (min 2 characters)");
            }

            // Check for invalid characters
            if (name.Contains("/") || name.Contains("\\") || name.Contains(":") ||
                name.Contains("*") || name.Contains("?") || name.Contains("\"") ||
                name.Contains("<") || name.Contains(">") || name.Contains("|"))
            {
                return (false, "Name contains invalid characters");
            }

            // Check if name is already taken (case-insensitive)
            var existingClient = _clients.Values.FirstOrDefault(c =>
                c.ClientId != excludeClientId &&
                c.ClientName.Equals(name, StringComparison.OrdinalIgnoreCase));

            if (existingClient != null)
            {
                return (false, "Name already taken");
            }

            return (true, null);
        }

        private string GenerateUniqueName(string baseName)
        {
            var name = baseName;
            int counter = 1;

            while (_clients.Values.Any(c => c.ClientName.Equals(name, StringComparison.OrdinalIgnoreCase)))
            {
                name = $"{baseName}_{counter}";
                counter++;
            }

            return name;
        }

        public bool IsNameAvailable(string name, string excludeClientId = null)
        {
            var validation = ValidateClientName(name, excludeClientId);
            return validation.IsValid;
        }

        public string SuggestAlternativeName(string requestedName)
        {
            if (IsNameAvailable(requestedName))
            {
                return requestedName;
            }

            // Try with numbers
            for (int i = 1; i <= 99; i++)
            {
                var suggestion = $"{requestedName}_{i}";
                if (IsNameAvailable(suggestion))
                {
                    return suggestion;
                }
            }

            // Fallback to timestamp
            return $"{requestedName}_{DateTime.Now:HHmmss}";
        }

        public async Task BroadcastAsync(string message)
        {
            var data = Encoding.UTF8.GetBytes(message);
            var disconnectedClients = new List<string>();

            foreach (var kvp in _clients)
            {
                try
                {
                    var clientInfo = kvp.Value;
                    if (clientInfo.TcpClient.Connected)
                    {
                        await clientInfo.TcpClient.GetStream().WriteAsync(data, 0, data.Length);
                    }
                    else
                    {
                        disconnectedClients.Add(kvp.Key);
                    }
                }
                catch (Exception)
                {
                    disconnectedClients.Add(kvp.Key);
                }
            }

            // Remove disconnected clients
            foreach (var clientId in disconnectedClients)
            {
                _clients.TryRemove(clientId, out _);
            }
        }

        public async Task SendToClientAsync(string clientId, string message)
        {
            if (_clients.TryGetValue(clientId, out var clientInfo))
            {
                try
                {
                    var data = Encoding.UTF8.GetBytes(message);
                    await clientInfo.TcpClient.GetStream().WriteAsync(data, 0, data.Length);
                }
                catch (Exception)
                {
                    // Client might be disconnected
                    _clients.TryRemove(clientId, out _);
                }
            }
        }

        public async Task SendToClientByNameAsync(string clientName, string message)
        {
            var targetClient = _clients.Values.FirstOrDefault(c =>
                c.ClientName.Equals(clientName, StringComparison.OrdinalIgnoreCase));

            if (targetClient != null)
            {
                await SendToClientAsync(targetClient.ClientId, message);
            }
        }

        public List<ClientInfo> GetConnectedClients()
        {
            return _clients.Values.ToList();
        }

        public ClientInfo GetClientById(string clientId)
        {
            _clients.TryGetValue(clientId, out var clientInfo);
            return clientInfo;
        }

        public ClientInfo GetClientByName(string clientName)
        {
            return _clients.Values.FirstOrDefault(c =>
                c.ClientName.Equals(clientName, StringComparison.OrdinalIgnoreCase));
        }

        public int ConnectedClientsCount => _clients.Count;
    }
}
