import urllib.request
import threading

def worker(n):
    url = "http://113.44.234.24/api/ping"
    for _ in range(5000):
        try:
            urllib.request.urlopen(url, timeout=5)
        except:
            pass

print("Starting stress test...")
threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
for t in threads:
    t.start()
for t in threads:
    t.join()
print("Done")
