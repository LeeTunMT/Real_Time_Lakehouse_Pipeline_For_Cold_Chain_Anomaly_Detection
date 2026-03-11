from confluent_kafka.admin import AdminClient
import sys
import time
from colorama import Fore, Style, init

# Khởi tạo màu sắc cho terminal
init(autoreset=True)

def check_cluster_health():
    print(f"{Fore.CYAN}{Style.BRIGHT}--- BẮT ĐẦU KIỂM TRA SỨC KHỎE KAFKA CLUSTER ---")
    
    # Cấu hình kết nối: Chỉ cần trỏ vào các Broker (cổng External)
    conf = {
        'bootstrap.servers': 'localhost:9094,localhost:9095,localhost:9096',
        'socket.timeout.ms': 10000,  # 10 giây timeout
    }

    print(f"{Fore.YELLOW}Đang kết nối tới: {conf['bootstrap.servers']} ...")

    try:
        # Tạo AdminClient để giao tiếp với Cluster
        admin_client = AdminClient(conf)
        
        # Lấy Metadata của Cluster (Thông tin cấu trúc hệ thống)
        # Đây là lệnh quan trọng nhất để xem Cluster có sống không
        metadata = admin_client.list_topics(timeout=10)

        # 1. Kiểm tra Cluster ID
        cluster_id = metadata.cluster_id
        print(f"\n{Fore.GREEN}✔ KẾT NỐI THÀNH CÔNG!")
        print(f"Cluster ID: {Fore.WHITE}{cluster_id}")

        # 2. Kiểm tra Controller
        # Trong KRaft mode, Controller ID sẽ tương ứng với node ID chúng ta cấu hình
        controller_id = metadata.controller_id
        print(f"Controller ID hiện tại: {Fore.MAGENTA}{controller_id}")
        if controller_id == 1:
             print(f"{Fore.GREEN}➜  CHÍNH XÁC: Controller đang là Node 1 (Node tách biệt).")
        else:
             print(f"{Fore.RED}➜  CẢNH BÁO: Controller không phải Node 1. Hãy kiểm tra lại logs.")

        # 3. Kiểm tra danh sách Brokers
        print(f"\n{Fore.CYAN}Danh sách các Broker đang hoạt động:")
        brokers = metadata.brokers
        active_brokers = []
        for node_id, broker_info in brokers.items():
            status = f"{Fore.GREEN}ONLINE"
            print(f" - Node ID: {node_id} | Host: {broker_info.host}:{broker_info.port} | Trạng thái: {status}")
            active_brokers.append(node_id)

        # Logic verify số lượng broker
        expected_brokers = {2, 3, 4} # Node 1 là controller, Node 2,3,4 là broker
        current_brokers = set(active_brokers)
        
        # Note: Node Controller (1) thường không hiện trong danh sách brokers metadata 
        # nếu nó set process.roles='controller' only.
        
        if {2, 3, 4}.issubset(current_brokers):
            print(f"\n{Fore.GREEN}{Style.BRIGHT}✔ ĐÁNH GIÁ: Hệ thống Multi-node hoạt động hoàn hảo!")
            print(f"{Fore.WHITE}Sẵn sàng cho High Throughput Data Pipeline.")
        else:
            print(f"\n{Fore.YELLOW}⚠ LƯU Ý: Số lượng Broker chưa đầy đủ 3 nodes (2, 3, 4). Đang có: {current_brokers}")

    except Exception as e:
        print(f"\n{Fore.RED}{Style.BRIGHT}✘ LỖI KẾT NỐI: Không thể truy cập Cluster.")
        print(f"{Fore.RED}Chi tiết lỗi: {e}")
        print(f"{Fore.YELLOW}Gợi ý: Kiểm tra xem Docker Containers đã 'Up' hoàn toàn chưa? (docker ps)")

if __name__ == "__main__":
    check_cluster_health()