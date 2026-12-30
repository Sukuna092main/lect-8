# Lecture 08 – Distributed Gossip & Quorum KV Store Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 8 (Lecture 08 – Consistency Protocols and Quorum Systems)
- **Nhóm bài tập:** Group 2 – Midterm Exam Labs
- **Tên bài tập:** Distributed Gossip & Quorum KV Store Simulator
- **Ngôn ngữ / Stack:** Python 3 (TCP Sockets, thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** 5 replica servers (`S1..S5`) combining Gifford Quorums (`NR`, `NW`), 2s Push-Pull Anti-Entropy gossip, and Tombstones.
- **Sản phẩm bàn giao (Deliverables):** Replica & proxy code, anti-entropy convergence & tombstone trace logs, design report.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **Gifford Quorum Voting Implementation (35%):** Configurable `NR`/`NW` thresholds and highest-version read resolution.
  - **Anti-Entropy Sync Logic (30%):** Periodic 2-second Push-Pull gossip synchronization between random peers.
  - **Tombstone Handling (25%):** Death Certificates (`is_tombstone`) for reliable distributed key deletions.
  - **Documentation (10%):** Clear code comments and architectural summary of convergence behavior.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Khởi chạy 5 replica server trên 5 terminal riêng (trong thư mục `lect8/`):**
   ```bash
   cd lect8
   python gossip_quorum.py S1 --paused
   python gossip_quorum.py S2 --paused
   python gossip_quorum.py S3 --paused
   python gossip_quorum.py S4 --paused
   python gossip_quorum.py S5 --paused
   ```
3. **Khởi chạy Client CLI ở terminal thứ 6:**
   ```bash
   python gossip_quorum.py client --nr 3 --nw 3
   ```
   Trong dấu nhắc `quorum>`, dùng các lệnh: `put`, `get`, `delete`, `status`, `quorum NR NW`, `order`, `sync`, `gossip on|off`.

---

## Ảnh chụp màn hình kết quả chạy chương trình

**Client CLI (`put`, `get`, `gossip on`, `delete` Tombstone & kiểm chứng `quorum 2 2`):**

![Client CLI phần 1 Lecture 08](screenshots/client_1.png)

![Client CLI phần 2 Lecture 08](screenshots/client_2.png)

**5 Replica Servers (`S1..S5` – `STORE ACK`, `PUSH-PULL`, `GOSSIP APPLY`):**

![Replica S1 Lecture 08](screenshots/s1.png)

![Replica S2 Lecture 08](screenshots/s2.png)

![Replica S3 Lecture 08](screenshots/s3.png)

![Replica S4 Lecture 08](screenshots/s4.png)

![Replica S5 Lecture 08](screenshots/s5.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Mã nguồn:** [gossip_quorum.py](gossip_quorum.py)  
**Môi trường:** Python 3, thư viện chuẩn, TCP trên localhost, kiểm thử tay bằng Bash và giao diện lệnh tương tác.  
**Log thực nghiệm:** [client.log](client.log), [S1.log](S1.log), [S2.log](S2.log), [S3.log](S3.log), [S4.log](S4.log), [S5.log](S5.log).

## 1. Mục tiêu

Xây dựng kho dữ liệu key-value gồm năm replica độc lập, kết hợp ba cơ chế:

- **Quorum voting:** thao tác đọc hoặc ghi phải nhận đủ quyền truy cập từ số replica yêu cầu.
- **Push-Pull Anti-Entropy:** các replica trao đổi trạng thái hai chiều để đồng bộ các bản ghi mới hơn.
- **Tombstone:** biểu diễn việc xóa bằng bản ghi có version mới, ngăn dữ liệu cũ xuất hiện lại khi đồng bộ.

Các tình huống thực nghiệm gồm ghi và đọc trên các nhóm replica khác nhau, đồng bộ thủ công và tự động, lan truyền dấu xóa, thay đổi cấu hình quorum và dừng một số server để kiểm tra khả năng tiếp tục phục vụ.

## 2. Kiến trúc hệ thống

### 2.1. Tiến trình và kết nối

```text
                       Client CLI
                  NR, NW, preferred order
                            |
                   TCP / JSON messages
                            |
          +--------+--------+--------+--------+
          |        |        |        |        |
          v        v        v        v        v
        +----+   +----+   +----+   +----+   +----+
        | S1 |   | S2 |   | S3 |   | S4 |   | S5 |
        +----+   +----+   +----+   +----+   +----+
        :6001    :6002    :6003    :6004    :6005

        Moi replica giu data va votes rieng trong RAM.
        Moi replica co mot gossip thread chon peer ngau nhien.
        Hai peer trao doi trang thai bang Push-Pull qua TCP.
```

Năm server chạy trong năm tiến trình Python riêng. Client là một tiến trình khác, kết nối trực tiếp tới các replica để xin quyền, đọc trạng thái và gửi bản ghi mới. Không có primary cố định điều phối mọi write.

Mỗi server dùng `socketserver.ThreadingTCPServer` để xử lý kết nối. `threading.RLock` bảo vệ dữ liệu cục bộ và quyền truy cập khi các handler và gossip thread cùng hoạt động.

### 2.2. Các thành phần chính

| Thành phần | Chức năng |
| --- | --- |
| `rpc()` | Gửi một message JSON kết thúc bằng newline qua TCP và đọc phản hồi. |
| `rank()` | Xác định thứ tự bản ghi bằng `(version_number, writer)`. |
| `validate_quorum()` | Kiểm tra ngưỡng đọc, ghi và hai điều kiện giao nhau. |
| `Node` | Giữ dữ liệu, cấp quyền truy cập, tiếp nhận write và đồng bộ với peer. |
| `Node.snapshot()` | Tạo bản sao trạng thái để gửi cho peer, bỏ qua key đang được giữ quyền. |
| `Node.merge()` | Áp dụng bản ghi mới hơn, bao gồm tombstone. |
| `Node.sync()` | Thực hiện một lượt trao đổi Push-Pull. |
| `Node.gossip_loop()` | Chờ theo chu kỳ 2 giây, chọn một peer ngẫu nhiên rồi đồng bộ. |
| `Client.operation()` | Thu phiếu, đọc hoặc ghi theo quorum, cuối cùng trả quyền đã xin. |
| `console()` | Cung cấp các lệnh thao tác và điều khiển thực nghiệm. |

## 3. Cấu trúc dữ liệu và quản lý version

Mỗi key ánh xạ tới một bản ghi gồm bốn trường:

| Trường | Ý nghĩa |
| --- | --- |
| `value` | Giá trị chuỗi; bằng `None` khi đánh dấu xóa. |
| `version_number` | Số phiên bản của riêng key đó. |
| `is_tombstone` | `True` nếu bản ghi biểu diễn thao tác xóa. |
| `writer` | Định danh duy nhất của thao tác ghi, dùng để phân định khi trùng số version. |

Ví dụ biểu diễn JSON của bản ghi `user1` đầu tiên trong log:

```json
{
  "value": "Bob",
  "version_number": 1,
  "is_tombstone": false,
  "writer": "55794c01966c4fada38b016211cfd575"
}
```

Version được quản lý theo từng key. Vì vậy, `user1`, `city`, `allkey` và `alive` đều có thể bắt đầu từ version 1 mà không mâu thuẫn.

Một write mới lấy version cao nhất trong write quorum rồi tăng thêm 1. Gossip không tạo version mới; nó chỉ sao chép bản ghi đã có. Khi hai bản có cùng số version, `writer` tạo thứ tự xác định để các node chọn cùng kết quả, không phụ thuộc thứ tự nhận message.

## 4. Quorum voting và xử lý yêu cầu

### 4.1. Điều kiện cấu hình

Với `N = 5`, cấu hình hợp lệ phải thỏa:

```text
1 <= NR <= 5
1 <= NW <= 5
NR + NW > 5
2 * NW > 5
```

Điều kiện thứ ba làm nhóm đọc và nhóm ghi giao nhau. Điều kiện thứ tư làm hai nhóm ghi giao nhau, để quyền truy cập tại node chung có thể ngăn hai thao tác ghi xung đột cùng thực hiện.

| Cấu hình | Kiểm tra | Ý nghĩa |
| --- | --- | --- |
| `NR=3, NW=3` | `3+3>5`, `2*3>5` | Đọc và ghi đều cần ba replica. |
| `NR=1, NW=5` | `1+5>5`, `2*5>5` | Đọc cần một replica, ghi cần cả năm. |
| `NR=2, NW=2` | `2+2<=5`, `2*2<=5` | Bị từ chối. |

Cấu hình cần được sử dụng nhất quán cho cùng key và giữa các client. Đổi ngưỡng đọc không tự tăng số replica đã nhận các write trước đó. Trong thực nghiệm, cấu hình `1/5` được dùng với key mới `allkey`.

### 4.2. Cấp và trả quyền

Mỗi thao tác tạo một `owner` duy nhất và lần lượt gửi `VOTE` tới các replica theo thứ tự ưu tiên. Replica chỉ cấp quyền nếu key chưa có owner khác giữ.

Quyền trong phiên bản này là độc quyền cho cả đọc và ghi. Cách làm đơn giản hóa việc bảo vệ trạng thái của key, nhưng cũng khiến các reader cùng key phải lần lượt lấy quyền.

Khi đủ số phiếu, client mới thực hiện bước tiếp theo. Nếu không đủ, client báo `QUORUM FAILED` và chưa gửi `STORE`. Khối `finally` gửi `RELEASE` tới các node đã được hỏi, kể cả trường hợp phản hồi xin quyền bị mất hoặc thao tác phát sinh lỗi.

Trong lúc key đang được giữ quyền, gossip không đưa key đó vào snapshot và không gộp bản nhận được cho key đó. Việc trao đổi mạng không được thực hiện trong khi giữ mutex cục bộ.

### 4.3. Đọc

Client lấy đủ `NR` phiếu rồi chọn bản ghi có `rank()` lớn nhất trong các phản hồi:

```text
Không có bản ghi tại cả read quorum -> MISSING
Bản mới nhất là tombstone           -> DELETED
Bản mới nhất còn hiệu lực           -> trả value
```

Client không chọn giá trị theo số đông và không lấy ngay phản hồi đầu tiên. Hai replica chưa có dữ liệu và một replica có version 1 vẫn phải trả bản version 1.

### 4.4. Ghi và xóa

Sau khi lấy đủ `NW` quyền, client tạo bản ghi với version mới rồi gửi `STORE` tới nhóm đã cấp quyền. Server kiểm tra owner, cấu trúc bản ghi và thứ tự version trước khi cập nhật bộ nhớ.

Chỉ khi nhận đủ `NW` ACK, client mới in `WRITE COMMITTED`. ACK xác nhận cập nhật trong RAM của replica, không phải xác nhận dữ liệu đã được ghi bền vững xuống đĩa.

Nếu lỗi xảy ra giữa các yêu cầu STORE và không nhận đủ ACK, chương trình báo `WRITE OUTCOME UNKNOWN`, vì một số replica có thể đã áp dụng bản ghi. Trường hợp này khác với không đủ phiếu trước khi bắt đầu ghi.

## 5. Gossip Push-Pull và tombstone

### 5.1. Đồng bộ hai chiều

Một lượt đồng bộ gồm:

1. Node khởi xướng chụp trạng thái cục bộ và gửi tới peer.
2. Peer giữ lại các bản ghi mới hơn từ trạng thái nhận được.
3. Peer trả trạng thái sau khi gộp.
4. Node khởi xướng lấy các bản mới hơn từ phản hồi.

Nhờ bước phản hồi chứa trạng thái, mỗi phía đều có thể bổ sung dữ liệu từ phía kia trong cùng một lượt. Đây là Push-Pull, không chỉ đẩy dữ liệu một chiều.

Khi bật gossip tự động, mỗi node chờ 2 giây giữa các lượt rồi chọn peer ngẫu nhiên. Thời gian thực tế của một vòng còn phụ thuộc thời gian kết nối và phản hồi. Nếu peer không khả dụng, lỗi được ghi log và vòng lặp tiếp tục.

`--paused` và `gossip off` tạm dừng đồng bộ tự động để quan sát dữ liệu cũ. Lệnh `sync SOURCE PEER` chủ động thực hiện một lượt đồng bộ, kể cả khi gossip đang tạm dừng.

### 5.2. Xóa bằng tombstone

Xóa `user1` đang ở version 1 tạo bản ghi mới:

```text
value = None
version_number = 2
is_tombstone = True
```

Bản ghi xóa vẫn được giữ trong `data` và gửi qua gossip. Khi một peer đưa `Bob` version 1 tới node đã có tombstone version 2, bản cũ không được áp dụng. Peer cũ có thể nhận lại tombstone trong chiều phản hồi.

Nếu chỉ loại key khỏi dictionary, bản dữ liệu cũ trên peer sẽ trông giống một bản ghi còn thiếu và có thể được đưa trở lại. Tombstone lưu rõ rằng dữ liệu đã bị xóa ở một version mới hơn.

Chương trình giữ tombstone trong bộ nhớ và chưa thực hiện garbage collection. Một lệnh PUT mới có version cao hơn vẫn có thể chủ động tạo lại key; điều đó khác với dữ liệu cũ tự xuất hiện lại.

## 6. Quy trình kiểm thử tay

### 6.1. Khởi động và lưu log

Từ thư mục gốc repository, chuyển tới thư mục chương trình trong mỗi terminal:

```bash
cd lect8
```

Mỗi lệnh sau chạy trong một terminal server riêng:

```bash
python -u gossip_quorum.py S1 --paused | tee S1.log
python -u gossip_quorum.py S2 --paused | tee S2.log
python -u gossip_quorum.py S3 --paused | tee S3.log
python -u gossip_quorum.py S4 --paused | tee S4.log
python -u gossip_quorum.py S5 --paused | tee S5.log
```

Terminal client:

```bash
python -u gossip_quorum.py client --nr 3 --nw 3 | tee client.log
```

Các lệnh dưới đây được nhập tại dấu nhắc `quorum>`, không nhập trực tiếp trong Bash. Các bước được thực hiện liên tiếp trên cùng cụm đang chạy.

### 6.2. Ghi quorum và đọc qua replica cũ

```text
put user1 Bob
status user1
order S5 S4 S3 S2 S1
get user1
```

Đối chiếu việc ghi thành công tại S1, S2, S3 trong khi S4, S5 chưa có dữ liệu. Lần đọc tiếp theo hỏi S5, S4, S3 và phải chọn `Bob` version 1 từ S3.

### 6.3. Push-Pull và hội tụ tự động

```text
put city HCM
sync S1 S4
status user1
status city
gossip on
```

Với thứ tự ưu tiên đang đảo ngược, `city=HCM` được ghi tại S5, S4, S3. Đồng bộ S1 với S4 phải đưa `user1` tới S4 và đưa `city` về S1.

Sau một số lượt gossip tự động, kiểm tra:

```text
status user1
status city
```

Quan sát đến khi cả năm replica cùng có `user1=Bob` và `city=HCM`, đều ở version 1.

### 6.4. Lan truyền tombstone

```text
gossip off
order S1 S2 S3 S4 S5
delete user1
status user1
order S5 S4 S3 S2 S1
get user1
sync S4 S1
status user1
gossip on
```

Lần đọc phải chọn tombstone version 2 dù hai phản hồi đầu còn giữ `Bob` version 1. Sau lượt đồng bộ thủ công, S4 cũng nhận tombstone. Tiếp tục kiểm tra đến khi cả năm node cùng ghi nhận việc xóa:

```text
status user1
```

### 6.5. Cấu hình quorum

```text
quorum 2 2
quorum 1 5
put allkey All
get allkey
quorum 3 3
order S1 S2 S3 S4 S5
```

Cấu hình `2/2` phải bị từ chối. Với `1/5`, write trên key mới `allkey` phải nhận ACK từ cả năm node, còn read chỉ cần một phiếu.

### 6.6. Dừng server để kiểm tra ngưỡng phục vụ

Dừng S4 và S5 bằng `Ctrl+C` tại các terminal tương ứng. Với S1, S2, S3 còn hoạt động:

```text
put alive Yes
get alive
```

Sau đó dừng thêm S3, chỉ còn S1 và S2:

```text
get alive
put insufficient No
quit
```

Hai thao tác cuối phải bị từ chối vì chỉ lấy được hai phiếu trong khi ngưỡng yêu cầu là ba.

## 7. Kết quả thực nghiệm

Các trích đoạn dưới đây lấy từ log đã lưu. Tiền tố lời nhắc `quorum>` được lược bỏ để dễ đọc. Log không chứa timestamp, nên không dùng nó để tính chính xác thời gian hội tụ hoặc số vòng cần thiết.

### 7.1. Write thành công trước khi toàn cụm hội tụ

Trích `client.log`:

```text
[WRITE ACK] S1: version=1
[WRITE ACK] S2: version=1
[WRITE ACK] S3: version=1
S4 {'ok': True, 'record': None, 'gossip': False}
S5 {'ok': True, 'record': None, 'gossip': False}
```

Client ghi nhận `user1=Bob` thành công với ACK từ S1, S2, S3. Kết quả STATE ngay sau đó cho thấy S4 và S5 vẫn chưa có bản ghi. Như vậy, hoàn tất write quorum không có nghĩa mọi replica đã được cập nhật.

Lần đọc theo thứ tự đảo ngược:

```text
[VOTE] S5: version=0
[VOTE] S4: version=0
[VOTE] S3: version=1
[READ] user1: 'Bob' | version=1
```

Hai replica thiếu dữ liệu không làm client trả về MISSING, vì replica giao với write quorum vẫn cung cấp version cao nhất.

### 7.2. Push-Pull bổ sung dữ liệu theo cả hai chiều

Trong `S1.log`:

```text
[S1] GOSSIP APPLY city={'value': 'HCM', 'version_number': 1, 'is_tombstone': False, 'writer': 'f854fb658bb642dc8d7aa56da069ad87'}
[S1] PUSH-PULL with S4
```

Trong `S4.log`:

```text
[S4] GOSSIP APPLY user1={'value': 'Bob', 'version_number': 1, 'is_tombstone': False, 'writer': '55794c01966c4fada38b016211cfd575'}
```

Sau lượt đồng bộ thủ công, client quan sát được S1 có `city=HCM` và S4 có `user1=Bob`, trong khi gossip tự động vẫn đang tạm dừng. Sau khi bật lại gossip, các kết quả STATE của cả năm node đều có hai bản ghi version 1 này.

### 7.3. Đọc và lan truyền dấu xóa

Sau DELETE, read quorum gồm hai node cũ và một node mới:

```text
[VOTE] S5: version=1
[VOTE] S4: version=1
[VOTE] S3: version=2
[READ] user1: DELETED | version=2
```

Client chọn tombstone version 2, không chọn giá trị `Bob` đang xuất hiện ở hai phản hồi còn lại.

Trong `S4.log`, dấu xóa được áp dụng qua gossip:

```text
[S4] GOSSIP APPLY user1={'value': None, 'version_number': 2, 'is_tombstone': True, 'writer': '37611e4e690843e4a323560fb94fc550'}
[S4] PUSH-PULL with S1
```

Trong `S5.log`:

```text
[S5] GOSSIP APPLY user1={'value': None, 'version_number': 2, 'is_tombstone': True, 'writer': '37611e4e690843e4a323560fb94fc550'}
```

Kết quả STATE sau khi bật lại gossip xác nhận cả năm replica cùng giữ tombstone version 2. Các lần trao đổi với bản `Bob` version 1 không làm mất dấu xóa trong tình huống thực nghiệm này.

### 7.4. Cấu hình không hợp lệ và cấu hình 1/5

Trích `client.log`:

```text
ERROR: Require 1<=NR,NW<=5, NR+NW>5 and 2*NW>5
[CONFIG] NR=1, NW=5
[WRITE ACK] S5: version=1
[WRITE ACK] S4: version=1
[WRITE ACK] S3: version=1
[WRITE ACK] S2: version=1
[WRITE ACK] S1: version=1
[VOTE] S5: version=1
[READ] allkey: 'All' | version=1
```

Write `allkey=All` có đủ năm ACK. Read kế tiếp chỉ lấy một phiếu từ S5 và trả về `All`. Client sau đó đổi lại `NR=3, NW=3` trước khi kiểm tra dừng server.

### 7.5. Ba node còn phục vụ được, hai node không đủ quorum

Sau khi dừng S4 và S5, log ghi nhận ba ACK cho key `alive` và read thành công:

```text
[WRITE ACK] S1: version=1
[WRITE ACK] S2: version=1
[WRITE ACK] S3: version=1
[READ] alive: 'Yes' | version=1
```

Khi dừng thêm S3, lần đọc thất bại:

```text
[VOTE] S1: version=1
[VOTE] S2: version=1
[VOTE] S3: unavailable: timed out
[VOTE] S4: unavailable: timed out
[VOTE] S5: unavailable: timed out
ERROR: QUORUM FAILED: got 2, need 3; no STORE sent
```

Lần PUT cho key `insufficient` cũng báo lỗi tương tự, với hai phiếu version 0 từ S1 và S2. Không có dòng STORE ACK cho key này trong các log server.

Các log S1 và S2 còn ghi nhận việc trao đổi với nhau giữa những lần báo peer khác không khả dụng. Lỗi kết nối tới node đã dừng được xử lý trong gossip loop, không làm hai server còn lại tự kết thúc.

### 7.6. Tổng hợp kết quả

| Chỉ tiêu | Kết quả đối chiếu từ log |
| --- | --- |
| Server khởi động | 5, tại các cổng 6001-6005. |
| Thao tác thay đổi dữ liệu thành công | 5: bốn PUT và một DELETE. |
| Tổng WRITE ACK trong log client | 17: `3 + 3 + 3 + 5 + 3`. |
| Read thành công | 4: `user1=Bob`, `user1=DELETED`, `allkey=All`, `alive=Yes`. |
| Thao tác bị từ chối vì thiếu quorum | 2: GET `alive` và PUT `insufficient`. |
| Cấu hình không hợp lệ bị từ chối | 1. |
| Key quan sát hội tụ thành dấu xóa | `user1`, tombstone version 2 trên cả năm node. |
| Key quan sát hội tụ thành giá trị | `city=HCM`, version 1 trên cả năm node. |

Các write thành công theo thứ tự ghi nhận:

| Thao tác | Key | Giá trị hoặc trạng thái | Version | Nhóm ACK trực tiếp |
| --- | --- | --- | --- | --- |
| PUT | `user1` | `Bob` | 1 | S1, S2, S3 |
| PUT | `city` | `HCM` | 1 | S5, S4, S3 |
| DELETE | `user1` | Tombstone | 2 | S1, S2, S3 |
| PUT | `allkey` | `All` | 1 | S5, S4, S3, S2, S1 |
| PUT | `alive` | `Yes` | 1 | S1, S2, S3 |

`user1` và `city` được quan sát hội tụ trước giai đoạn dừng server. `allkey` được ghi trực tiếp vào cả năm node. `alive` được ghi sau khi S4 và S5 đã dừng, nên chỉ có bản ghi trên S1, S2, S3 trong log; không kết luận key này đã hội tụ tới năm node.

## 8. Phân tích khả năng phục vụ và giới hạn

Với `N=5`, `NR=NW=3`, mỗi thao tác cần ba node đang phản hồi và có thể cấp quyền cho key. Khi các bản ghi cần thiết vẫn nằm trên những replica còn hoạt động, việc thiếu hai node không làm ngừng đọc hoặc ghi trong các tình huống đã thực hiện. Thiếu ba node thì số phiếu tối đa còn lại chỉ là hai, không đủ ngưỡng.

Gossip phục vụ hội tụ dữ liệu; nó không thay thế điều kiện quorum. Hai node còn sống vẫn có thể trao đổi với nhau nhưng client vẫn phải từ chối thao tác yêu cầu ba phiếu.

Các giới hạn của phiên bản hiện tại:

- Dữ liệu và quyền vote nằm trong RAM. Khởi động lại node tạo trạng thái rỗng; chưa có lưu trữ bền vững hoặc thủ tục gia nhập lại bảo đảm an toàn sau mất trạng thái.
- Quyền đọc cũng là độc quyền, nên nhiều reader cùng key có thể tranh chấp quyền.
- Chưa có cơ chế phục hồi quyền vote nếu client bị kết thúc đột ngột trước khi RELEASE.
- Ghi lỗi giữa chừng có thể để lại cập nhật trên một phần replica. Chương trình báo kết quả chưa xác định thay vì khẳng định giao dịch đã rollback; chưa có giao thức phục hồi ghi nguyên tử cho tình huống này.
- Read chọn version cao nhất nhưng không thực hiện read repair hoặc write-back; việc hội tụ các bản còn cũ dựa vào gossip hoặc SYNC.
- Mỗi lượt Push-Pull chuyển toàn bộ trạng thái đủ điều kiện. Khi số key tăng, cần cân nhắc digest hoặc delta để giảm lưu lượng.
- Chưa thu gom tombstone, nhằm giữ thông tin xóa trong suốt vòng đời mô phỏng.
- Cấu hình quorum là cấu hình của từng client, chưa có cơ chế phối hợp đổi cấu hình toàn cụm. Điều kiện giao nhau phải áp dụng cho các read và write thực tế của cùng key.
- Log không có timestamp nên chỉ xác nhận thứ tự cục bộ và các trạng thái quan sát được, không đo chính xác độ trễ hoặc tốc độ hội tụ.

Phiên kiểm thử ghi nhận các trường hợp quorum, Push-Pull, tombstone và thiếu replica nêu trên. Không dùng kết quả này để khẳng định đã kiểm chứng đầy đủ hành vi dưới ghi đồng thời, client chết giữa thao tác hoặc phục hồi sau mất dữ liệu RAM.

## 9. Kết luận

Hệ thống thực hiện được kho key-value trên năm tiến trình TCP với ngưỡng đọc/ghi cấu hình được và đồng bộ Push-Pull giữa các replica. Kết quả thực nghiệm cho thấy client chọn đúng version cao nhất trong read quorum, hai peer bổ sung dữ liệu theo cả hai chiều và tombstone version 2 được lan truyền tới cả năm node.

Với cấu hình `3/3`, thao tác tiếp tục thành công khi còn ba replica và bị từ chối khi chỉ còn hai replica. Các kết quả minh họa sự kết hợp giữa quyền truy cập theo quorum, thứ tự version và sao chép nền để quản lý dữ liệu tạm thời chưa đồng nhất.
