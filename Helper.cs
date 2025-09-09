using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace tm.socket.connection
{
    public class ClientInfo
    {
        public string ClientId { get; set; }
        public string ClientName { get; set; }
        public TcpClient TcpClient { get; set; }
        public DateTime ConnectedAt { get; set; }
    }

    // Event arguments for client events
    public class ClientEventArgs : EventArgs
    {
        public string ClientId { get; set; }
        public string ClientName { get; set; }
        public string Message { get; set; }
        public bool Success { get; set; } = true;
        public string ErrorMessage { get; set; }
    }

    public class MessageEventArgs : EventArgs
    {
        public string Message { get; set; }
        public string FromClientId { get; set; }
        public string FromClientName { get; set; }
    }

    public class NameValidationEventArgs : EventArgs
    {
        public string ClientId { get; set; }
        public string RequestedName { get; set; }
        public string OldName { get; set; }
        public bool IsAllowed { get; set; }
        public string Reason { get; set; }
    }
}
