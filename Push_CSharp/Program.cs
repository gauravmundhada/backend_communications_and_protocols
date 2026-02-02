using System.ComponentModel.Design;
using System.Diagnostics;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;

class Program
{
    static List<WebSocket> connections = new();
    static async Task Main()
    {
        HttpListener listener = new();
        listener.Prefixes.Add("http://localhost:8080/");
        listener.Start();

        Console.WriteLine("Server listening on port 8080");

        while (true)
        {
            HttpListenerContext context = await listener.GetContextAsync();

            // only accept WebSocket requests
            if (!context.Request.IsWebSocketRequest)
            {
                context.Response.StatusCode = 400;
                context.Response.Close();
                continue;
            }

            HttpListenerWebSocketContext wsContext = await context.AcceptWebSocketAsync(null);

            WebSocket socket = wsContext.WebSocket;
            connections.Add(socket);

            Console.WriteLine($"Client connected : {context.Request.RemoteEndPoint}");

            await BroadcastAsync("A user has connected.");

            _ = HandleClient(socket);
        }

    }

    static async Task HandleClient(WebSocket socket)
    {
       byte[] buffer = new byte[1024];

       try
        {
            while (socket.State == WebSocketState.Open)
            {
                var result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    connections.Remove(socket);
                    await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closed", CancellationToken.None);
                    break;
                }

                string message = Encoding.UTF8.GetString(buffer, 0, result.Count);

                await BroadcastAsync($"User says: {message}");
            }
        }
        catch
        {
            connections.Remove(socket);
        }
    }

    private static async Task BroadcastAsync(string msg)
    {
        byte[] data = Encoding.UTF8.GetBytes(msg);
        
        foreach (WebSocket ws in connections)
        {
            await ws.SendAsync(new ArraySegment<byte>(data), WebSocketMessageType.Text, true, CancellationToken.None);
        }
    }
}