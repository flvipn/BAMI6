using Grpc.Core;
using Grpc.Net.Client;
using Iepan_Flaviu_gRPCService;
using Microsoft.AspNetCore.Mvc;
using System.Threading;
namespace Iepan_Flaviu_gRPCService.Services
{
    public class GreeterService(ILogger<GreeterService> logger) : Greeter.GreeterBase
    {
        public override Task<SResponse> SendStatus(SRequest request, ServerCallContext
        context)
        {
            List<StatusInfo> statusList = StatusRepo();
            SResponse sRes = new SResponse();
            sRes.StatusInfo.AddRange(statusList.Skip(request.No - 1).Take(1));
            return Task.FromResult(sRes);
        }
        public List<StatusInfo> StatusRepo()
        {
            List<StatusInfo> statusList = new List<StatusInfo> {
            new StatusInfo { Author = "Randy", Description = "Task 1 in progess"},
            new StatusInfo { Author = "John", Description = "Task 1 just started"},
            new StatusInfo { Author = "Miriam", Description = "Finished all tasks"},
            new StatusInfo { Author = "Petra", Description = "Task 2 finished"},
            new StatusInfo { Author = "Steve", Description = "Task 2 in progress"}
 };
            return statusList;
        }
        public override async Task SendStatusSS(SRequest request, IServerStreamWriter<SResponse> responseStream, ServerCallContext context)
        {

            List<StatusInfo> statusList = StatusRepo();

            // 2. LOGICA DE FILTRARE (Aici folosim parametrul primit!)
            // Dacă clientul cere 1, sărim 0. Dacă cere 3, sărim 2 (ca să începem cu al 3-lea).
            // Dacă cere 0 sau ceva negativ, îi dăm tot (Skip 0).
            int elementeDeSarit = request.No > 0 ? request.No - 1 : 0;

            var listaFiltrata = statusList.Skip(elementeDeSarit).ToList();

            foreach (var status in listaFiltrata)
            {

                if (context.CancellationToken.IsCancellationRequested)
                {
                    break;
                }

                var sRes = new SResponse();
                sRes.StatusInfo.Add(status);


                await responseStream.WriteAsync(sRes);

                await Task.Delay(1000);
            }
        }
        public override async Task<SResponse> SendStatusCS(IAsyncStreamReader<SRequest>
requestStream, ServerCallContext context)
        {
            List<StatusInfo> statusList = StatusRepo();
            SResponse sRes = new SResponse();
            await foreach (var message in requestStream.ReadAllAsync())
            {
                sRes.StatusInfo.Add(statusList.Skip(message.No - 1).Take(1));
            }
            return sRes;
        }
        public override async Task SendStatusBD(IAsyncStreamReader<SRequest> requestStream,
IServerStreamWriter<SResponse> responseStream, ServerCallContext context)
        {
            List<StatusInfo> statusList = StatusRepo();
            SResponse sRes;
            await foreach (var message in requestStream.ReadAllAsync())
            {
                sRes = new SResponse();
                sRes.StatusInfo.Add(statusList.Skip(message.No - 1).Take(1));
                await responseStream.WriteAsync(sRes);
            }
        }

    }
}
