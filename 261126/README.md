```
Đề bài: Viết tool kiểm tra trạng thái sống/chết của một danh sách URL đọc từ file urls.txt hoặc urls.json.    
Input: Danh sách 50–100 URLs, số lượng worker tối đa (-workers=5), timeout cho mỗi request (-timeout=3s).
Chức năng:    
Dùng Worker Pool (không spawn 100 goroutines cùng lúc nếu -workers=5).
Đo thời gian phản hồi (latency), HTTP status code, hoặc lỗi nếu timeout/unreachable.
Xuất báo cáo tổng hợp: tổng số URL, số lượng OK/Fail, URL chậm nhất/nhanh nhất.
Kiến thức Go by Example áp dụng: goroutines, channels, worker-pools, waitgroups, context, http-client, time.
```