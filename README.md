import sqlite3
import hashlib
import datetime
import time
import json
import random

# ==========================================
# ۱. شبیه‌سازی زیرساخت‌های توزیع‌شده (Distributed Systems)
# ==========================================
class FakeRedis:
    """کش کردن داده‌ها در رم برای سرعت بالا (مبحث ۸۷)"""
    def __init__(self):
        self.cache = {}
    def set(self, key, value, ttl=60):
        self.cache[key] = {"value": value, "expire": time.time() + ttl}
    def get(self, key):
        if key in self.cache and time.time() < self.cache[key]["expire"]:
            return self.cache[key]["value"]
        return None

class FakeKafka:
    """صف پیام برای پردازش غیرهمزمان (مبحث ۹۶)"""
    def __init__(self):
        self.queue = []
    def produce(self, topic, message):
        self.queue.append({"topic": topic, "message": message})
    def consume(self):
        if self.queue:
            return self.queue.pop(0)
        return None

class RateLimiter:
    """محدودیت نرخ درخواست برای جلوگیری از اسپم (مبحث ۱۸۶)"""
    def __init__(self, max_requests=5, time_window=60):
        self.requests = {}
        self.max_requests = max_requests
        self.time_window = time_window
    def is_allowed(self, user):
        now = time.time()
        if user not in self.requests:
            self.requests[user] = []
        self.requests[user] = [t for t in self.requests[user] if now - t < self.time_window]
        if len(self.requests[user]) < self.max_requests:
            self.requests[user].append(now)
            return True
        return False

# ==========================================
# ۲. هسته اصلی تکا گرام (Core Architecture)
# ==========================================
class TekaGramCore:
    def __init__(self):
        self.conn = sqlite3.connect('tekagram_pro.db')
        self.cursor = self.conn.cursor()
        self.cache = FakeRedis()
        self.queue = FakeKafka()
        self.limiter = RateLimiter()
        self.init_db()

    def init_db(self):
        # جدول کاربران
        self.cursor.execute('''CREATE TABLE IF NOT EXISTS users (
            username TEXT PRIMARY KEY, password_hash TEXT, is_vip INTEGER, warnings INTEGER)''')
        # جدول پیام‌ها
        self.cursor.execute('''CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY, sender TEXT, content TEXT, status TEXT)''')
        # جدول رویدادها (Event Sourcing - مبحث ۱۸۲)
        self.cursor.execute('''CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY, event_type TEXT, payload TEXT, timestamp TEXT)''')
        self.conn.commit()

    def log_event(self, event_type, payload):
        time_now = datetime.datetime.now().strftime("%H:%M:%S")
        self.cursor.execute("INSERT INTO events (event_type, payload, timestamp) VALUES (?, ?, ?)",
                            (event_type, json.dumps(payload), time_now))
        self.conn.commit()

    def hash_pass(self, password):
        return hashlib.sha256(password.encode()).hexdigest()

    def register(self, username, password):
        try:
            self.cursor.execute("INSERT INTO users VALUES (?, ?, 0, 0)", (username, self.hash_pass(password)))
            self.conn.commit()
            self.log_event("USER_REGISTERED", {"user": username})
            return "✅ ثبت نام موفق."
        except sqlite3.IntegrityError:
            return "❌ نام کاربری تکراری است."

    def login(self, username, password):
        self.cursor.execute("SELECT password_hash, warnings FROM users WHERE username=?", (username,))
        res = self.cursor.fetchone()
        if res and res[0] == self.hash_pass(password):
            if res[1] >= 3:
                return "⛔️ اکانت شما بن شده است!"
            # تولید توکن امنیتی (JWT)
            token = hashlib.md5(f"{username}{time.time()}".encode()).hexdigest()
            self.cache.set(f"token_{username}", token, ttl=3600)
            return f"👑 خوش آمدی {username}! | توکن شما: {token[:10]}..."
        return "❌ اطلاعات اشتباه است."

    def send_message(self, sender, content):
        if not self.limiter.is_allowed(sender):
            return "⚠️ شما اسپم می کنید! کمی صبر کنید."
        # پیام به جای ذخیره مستقیم، به صف کافکا میره
        self.queue.produce("new_message", {"sender": sender, "content": content})
        self.log_event("MESSAGE_QUEUED", {"sender": sender})
        return "📤 پیام شما در صف قرار گرفت..."

    def process_message_queue(self):
        msg = self.queue.consume()
        if msg:
            data = msg["message"]
            time_now = datetime.datetime.now().strftime("%H:%M")
            self.cursor.execute("INSERT INTO messages (sender, content, status) VALUES (?, ?, ?)", 
                                (data["sender"], data["content"], f"ارسال شده در {time_now}"))
            self.conn.commit()
            return f"⚙️ [سیستم]: پیام از {data['sender']} پردازش و ذخیره شد."
        return None

    def get_feed(self):
        # استفاده از کش برای سرعت بالا (CQRS)
        cached_feed = self.cache.get("global_feed")
        if cached_feed:
            return f"⚡ [از کش]:\n{cached_feed}"
        
        self.cursor.execute("SELECT id, sender, content, status FROM messages ORDER BY id DESC LIMIT 5")
        msgs = self.cursor.fetchall()
        feed_text = ""
        for m in msgs:
            feed_text += f"ID: {m[0]} | 💬 {m[1]}: {m[2]} ({m[3]})\n"
            
        self.cache.set("global_feed", feed_text, ttl=10)
        return f"🐢 [از دیتابیس]:\n{feed_text}"

# ==========================================
# ۳. رابط کاربری (CLI)
# ==========================================
def main():
    app = TekaGramCore()
    current_user = None

    while True:
        if current_user:
            sys_msg = app.process_message_queue()
            if sys_msg: print(sys_msg)

            print(f"\n=== چت روم {current_user} ===")
            print("1. ارسال پیام (صف پیام)")
            print("2. دیدن فید (کش و CQRS)")
            print("3. خروج")
            choice = input("انتخاب: ")

            if choice == '1':
                msg = input("متن پیام: ")
                print(app.send_message(current_user, msg))
            elif choice == '2':
                print(app.get_feed())
            elif choice == '3':
                current_user = None
        else:
            print("\n=== تکا گرام پرو ===")
            print("1. ثبت نام")
            print("2. ورود (JWT)")
            print("3. خروج از برنامه")
            choice = input("انتخاب: ")

            if choice == '1':
                u = input("نام کاربری: ")
                p = input("پسورد: ")
                print(app.register(u, p))
            elif choice == '2':
                u = input("نام کاربری: ")
                p = input("پسورد: ")
                res = app.login(u, p)
                print(res)
                if "خوش آمدی" in res:
                    current_user = u
            elif choice == '3':
                print("خداحافظ فرمانده!")
                break

if __name__ == "__main__":
    main()# TekaGram