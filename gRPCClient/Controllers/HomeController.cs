using System.Threading;
using Grpc.Core;
using Grpc.Net.Client;
using gRPCClient.Models;
using Microsoft.AspNetCore.Mvc;
using System.Diagnostics;
using Uyen_LeThiPhuong_gRPCService; // Namespace từ file Proto
using Uyen_LeThiPhuong_gRPCService;

namespace gRPCClient.Controllers
{
    public class HomeController : Controller
    {
        
            private readonly ILogger<HomeController> _logger;

            public HomeController(ILogger<HomeController> logger)
            {
                _logger = logger;
            }

        public async Task<IActionResult> Unary(int? id)
        {
            // Nếu user không nhập id thì mặc định lấy id = 3 (hoặc số nào bạn muốn)
            int requestId = id ?? 3;

            var channel = GrpcChannel.ForAddress("https://localhost:7267");
            var client = new Greeter.GreeterClient(channel);

            // Truyền biến requestId vào
            var reply = await client.SendStatusAsync(new SRequest { No = requestId });

            return View("ShowStatus", (object)ChangetoDictionary(reply));
        }

        private Dictionary<string, string> ChangetoDictionary(SResponse response)
            {
                Dictionary<string, string> statusDict = new Dictionary<string, string>();
                foreach (StatusInfo status in response.StatusInfo)
                {
                    // Code của cô giáo viết ngắn gọn:
                    statusDict.Add(status.Author, status.Description);
                }
                return statusDict;
            }
        public async Task<IActionResult> ServerStreaming()
        // Lưu ý: Thay đổi port 5001 bằng port thực tế server gRPC của bạn (xem trong launchSettings.json của server)
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7267");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            // Tạo token hủy sau 5 giây

            var cts = new CancellationTokenSource();
            cts.CancelAfter(TimeSpan.FromSeconds(5));

            using (var call = client.SendStatusSS(new SRequest { }, cancellationToken:
cts.Token))
            {
                try
                {
                    // Đọc dòng dữ liệu server trả về
                    await foreach (var message in call.ResponseStream.ReadAllAsync())
                    {
                        // Thêm vào dictionary để hiển thị (Lấy phần tử đầu tiên trong list trả về)
                        statusDict.Add(message.StatusInfo[0].Author,
message.StatusInfo[0].Description);
                    }
                }
                catch (RpcException ex) when (ex.StatusCode ==
Grpc.Core.StatusCode.Cancelled)
                {
                    // Log Stream cancelled 
                }
            }
            // Xử lý khi stream bị hủy (hết giờ) - có thể log ra console

            return View("ShowStatus", (object)statusDict);
        }
        public async Task<IActionResult> ClientStreaming()
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7267");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            // Mảng các ID muốn lấy status
            int[] statuses = { 3, 2, 4 };

            using (var call = client.SendStatusCS())
            // Gửi lần lượt các ID lên server
            {
                foreach (var sT in statuses)
                // Báo cho server biết đã gửi xong
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                // Đợi server trả về kết quả tổng hợp
                await call.RequestStream.CompleteAsync();

                SResponse sRes = await call.ResponseAsync;

                foreach (StatusInfo status in sRes.StatusInfo)
                    statusDict.Add(status.Author, status.Description);
            }

            return View("ShowStatus", (object)statusDict);
        }
        public async Task<IActionResult> BiDirectionalStreaming()
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7267");
            var client = new Greeter.GreeterClient(channel);

            Dictionary<string, string> statusDict = new Dictionary<string, string>();

            using (var call = client.SendStatusBD())
            // Tạo một Task riêng để lắng nghe phản hồi từ Server
            {
                var responseReaderTask = Task.Run(async () =>
                {
                    while (await call.ResponseStream.MoveNext())
                    {
                        var response = call.ResponseStream.Current;
                        foreach (StatusInfo status in response.StatusInfo)
                            statusDict.Add(status.Author, status.Description);
                    }
                });
                // Gửi các request lên Server

                int[] statusNo = { 3, 2, 4 };
                foreach (var sT in statusNo)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }

                await call.RequestStream.CompleteAsync(); // Báo đã gửi xong
                await responseReaderTask;// Đợi đọc xong hết phản hồi
            }
            return View("ShowStatus", (object)statusDict);
        }
    }
}