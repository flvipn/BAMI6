using Grpc.Core;
using Grpc.Net.Client;
using gRPCClient.Models;
using Iepan_Flaviu_gRPCService;
using Microsoft.AspNetCore.Mvc;
using System.Diagnostics;

namespace gRPCClient.Controllers
{
    public class HomeController : Controller
    {

        // logica de conectare aici ca sa nu se repete in fiecare metoda
        private GrpcChannel GetChannel()
        {
            var httpHandler = new HttpClientHandler();

            httpHandler.ServerCertificateCustomValidationCallback =
                HttpClientHandler.DangerousAcceptAnyServerCertificateValidator;

            return GrpcChannel.ForAddress("https://localhost:7179", new GrpcChannelOptions
            {
                HttpHandler = httpHandler
            });
        }

        public IActionResult Index()
        {
            return View();
        }

        public IActionResult Privacy()
        {
            return View();
        }

        [ResponseCache(Duration = 0, Location = ResponseCacheLocation.None, NoStore = true)]
        public IActionResult Error()
        {
            return View(new ErrorViewModel { RequestId = Activity.Current?.Id ?? HttpContext.TraceIdentifier });
        }

        // --- METODE MODIFICATE PENTRU PARAMETRIZARE ---

        // 1. UNARY
        // Se apelează așa: https://localhost:port/Home/Unary/3
        public async Task<IActionResult> Unary(int id = 1) // Default 1 dacă nu se dă nimic
        {
            var channel = GetChannel();
            var client = new Greeter.GreeterClient(channel);

            var reply = await client.SendStatusAsync(new SRequest { No = id });

            return View("ShowStatus", (object)ChangetoDictionary(reply));
        }

        // 2. SERVER STREAMING
        // Se apelează așa: https://localhost:port/Home/ServerStreaming/1
        public async Task<IActionResult> ServerStreaming(int id = 1)
        {
            var channel = GetChannel();
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            var cts = new CancellationTokenSource();
            cts.CancelAfter(TimeSpan.FromSeconds(5));

            try
            {
                
                using (var call = client.SendStatusSS(new SRequest { No = id }, cancellationToken: cts.Token))
                {
                    await foreach (var message in call.ResponseStream.ReadAllAsync())
                    {
                        if (message.StatusInfo.Count > 0)
                        {
                            var info = message.StatusInfo[0];
                            statusDict.TryAdd(info.Author, info.Description);
                        }
                    }
                }
            }
            catch (RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.Cancelled)
            {
                // Timeout
            }

            return View("ShowStatus", (object)statusDict);
        }

        // 3. CLIENT STREAMING
        // Se apelează așa: https://localhost:port/Home/ClientStreaming?ids=3&ids=2&ids=4
        public async Task<IActionResult> ClientStreaming([FromQuery] int[] ids)
        {
            var channel = GetChannel();
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();

 
            if (ids == null || ids.Length == 0)
            {
                ids = new int[] { 3, 2, 4 };
            }

            using (var call = client.SendStatusCS())
            {
                foreach (var sT in ids)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                await call.RequestStream.CompleteAsync();

                SResponse sRes = await call.ResponseAsync;
                foreach (StatusInfo status in sRes.StatusInfo)
                    statusDict.TryAdd(status.Author, status.Description);
            }
            return View("ShowStatus", (object)statusDict);
        }

        // 4. BI-DIRECTIONAL STREAMING
        // Se apelează așa: https://localhost:port/Home/BiDirectionalStreaming?ids=3&ids=4
        public async Task<IActionResult> BiDirectionalStreaming([FromQuery] int[] ids)
        {
            var channel = GetChannel();
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();


            if (ids == null || ids.Length == 0)
            {
                ids = new int[] { 3, 2, 4 };
            }

            using (var call = client.SendStatusBD())
            {
                var responseReaderTask = Task.Run(async () =>
                {
                    while (await call.ResponseStream.MoveNext())
                    {
                        var response = call.ResponseStream.Current;
                        foreach (StatusInfo status in response.StatusInfo)
                            statusDict.TryAdd(status.Author, status.Description);
                    }
                });

                foreach (var sT in ids)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                await call.RequestStream.CompleteAsync();
                await responseReaderTask;
            }
            return View("ShowStatus", (object)statusDict);
        }

        private Dictionary<string, string> ChangetoDictionary(SResponse response)
        {
            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            foreach (StatusInfo status in response.StatusInfo)
                statusDict.TryAdd(status.Author, status.Description);
            return statusDict;
        }
    }
}