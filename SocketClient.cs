using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace tm.socket.connection
{
    internal class SocketClient
    {
        private TcpClient _tcpClient;
        private NetworkStream _stream;
        private CancellationTokenSource _cancellationTokenSource;
        private bool _isConnected;
        private string _clientName;

        public event EventHandler<MessageEventArgs> MessageReceived;
        public event EventHandler Connected;
        public event EventHandler Disconnected;
        public event EventHandler<ClientEventArgs> NameChanged;
        public event EventHandler<ClientEventArgs> NameChangeRejected;

        public bool IsConnected => _isConnected && _tcpClient?.Connected == true;
        public string ClientName
        {
            get => _clientName;
            private set => _clientName = value;
        }

        public SocketClient(string clientName = null)
        {
            _clientName = clientName ?? $"Client_{DateTime.Now:HHmmss}";
        }

        public async Task<bool> ConnectAsync(string serverAddress, int port, string clientName = null)
        {
            if (_isConnected) return true;

            try
            {
                _tcpClient = new TcpClient();
                await _tcpClient.ConnectAsync(serverAddress, port);
                _stream = _tcpClient.GetStream();
                _isConnected = true;
                _cancellationTokenSource = new CancellationTokenSource();

                // Set client name if provided
                if (!string.IsNullOrEmpty(clientName))
                {
                    _clientName = clientName;
                    await SendNameToServerAsync();
                }

                Connected?.Invoke(this, EventArgs.Empty);

                _ = Task.Run(async () => await ReceiveMessagesAsync(_cancellationTokenSource.Token));

                return true;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Connection failed: {ex.Message}");
                return false;
            }
        }

        private async Task SendNameToServerAsync()
        {
            if (!string.IsNullOrEmpty(_clientName))
            {
                await SendMessageAsync($"/setname {_clientName}");
            }
        }

        public async Task SetClientNameAsync(string newName)
        {
            if (string.IsNullOrEmpty(newName) || newName.Length > 50) return;

            _clientName = newName;
            if (_isConnected)
            {
                await SendMessageAsync($"/setname {newName}");
            }
        }

        public async Task<bool> ConnectAsync(string serverAddress, int port)
        {
            return await ConnectAsync(serverAddress, port, null);
        }

        public void Disconnect()
        {
            if (!_isConnected) return;

            _isConnected = false;
            _cancellationTokenSource?.Cancel();
            _stream?.Close();
            _tcpClient?.Close();

            Disconnected?.Invoke(this, EventArgs.Empty);
        }

        private async Task ReceiveMessagesAsync(CancellationToken cancellationToken)
        {
            var buffer = new byte[1024];

            try
            {
                while (!cancellationToken.IsCancellationRequested && _isConnected && _tcpClient.Connected)
                {
                    var bytesRead = await _stream.ReadAsync(buffer, 0, buffer.Length, cancellationToken);

                    if (bytesRead == 0)
                    {
                        // Server disconnected
                        break;
                    }

                    var message = Encoding.UTF8.GetString(buffer, 0, bytesRead);

                    // Handle server responses for name changes
                    if (message.StartsWith("/namechanged "))
                    {
                        var newName = message.Substring(13).Trim();
                        _clientName = newName;
                        NameChanged?.Invoke(this, new ClientEventArgs
                        {
                            ClientName = newName,
                            Message = $"Name successfully changed to '{newName}'",
                            Success = true
                        });
                    }
                    else if (message.StartsWith("/nameerror "))
                    {
                        var errorMessage = message.Substring(11).Trim();
                        NameChangeRejected?.Invoke(this, new ClientEventArgs
                        {
                            ClientName = _clientName,
                            Message = errorMessage,
                            Success = false,
                            ErrorMessage = errorMessage
                        });
                    }
                    else
                    {
                        MessageReceived?.Invoke(this, new MessageEventArgs { Message = message });
                    }
                }
            }
            catch (Exception ex)
            {
                if (!cancellationToken.IsCancellationRequested)
                {
                    Console.WriteLine($"Error receiving messages: {ex.Message}");
                }
            }
            finally
            {
                if (_isConnected)
                {
                    Disconnect();
                }
            }
        }

        public async Task SendMessageAsync(string message)
        {
            if (!_isConnected || _stream == null) return;

            try
            {
                var data = Encoding.UTF8.GetBytes(message);
                await _stream.WriteAsync(data, 0, data.Length);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error sending message: {ex.Message}");
            }
        }
    }
}
