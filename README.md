# Crypto Volume Spike Telegram Bot

Bot Python tự động quét thị trường Crypto theo thời gian thực để phát hiện **đột biến khối lượng giao dịch (Volume Spike)** và gửi cảnh báo về Telegram.

## Tính năng chính
1. **Lọc Market Cap (CoinGecko API):** Lấy danh sách coin có Market Cap từ `$100,000,000` trở lên, tự động cache vào `state.json` và làm mới mỗi 8 giờ (tránh tốn request).
2. **Đối chiếu sàn Binance:** Lọc các coin đạt chuẩn đang giao dịch cặp `USDT` trên Binance Spot hoặc Futures (`BINANCE_MARKET_TYPE`).
3. **Phát hiện Volume Spike:** So sánh Volume (USDT) của nến hiện tại / nến vừa đóng với Volume trung bình của 20 cây nến trước đó. Khi gấp `>= 3.0x` và đạt Volume tối thiểu (`>= 500,000 USDT`), bot bắn cảnh báo HTML kèm link TradingView & Binance.
4. **Chống spam thông báo:** Lưu lịch sử cảnh báo trong `state.json` với thời gian chờ (`COOLDOWN_MINUTES=60`).

## Cấu trúc thư mục
- `bot.py`: Chương trình chính của bot.
- `.env`: File cấu hình (Token Telegram, Chat ID, thông số lọc).
- `.env.example`: File mẫu cấu hình.
- `requirements.txt`: Danh sách thư viện cần thiết.
- `state.json`: Lưu cache Market Cap và lịch sử cooldown chống spam.

## Hướng dẫn cài đặt & chạy

### 1. Tạo môi trường ảo và cài thư viện
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Cấu hình `.env`
Mở file `.env` và điền thông tin Telegram của bạn:
- `TELEGRAM_BOT_TOKEN`: Token lấy từ `@BotFather`.
- `TELEGRAM_CHAT_ID`: Chat ID cá nhân hoặc Group/Channel nhận cảnh báo.

### 3. Chạy thử 1 vòng quét (Test)
```powershell
python bot.py --once
```

### 4. Chạy Bot 24/7
```powershell
python bot.py
```
