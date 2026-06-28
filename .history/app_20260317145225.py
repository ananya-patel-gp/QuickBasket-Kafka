"""
Blinkit-Style Grocery Delivery App — Single File Flask Application
"""
import os, json, math, random, sqlite3, hashlib, time
from datetime import datetime
from flask import (Flask, request, redirect, url_for, session, jsonify,render_template_string, g)

app = Flask(__name__)
app.secret_key = 'blinkit-secret-key-2024'
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'blinkit.db')
DARK_STORE_LAT = 14.4644
DARK_STORE_LNG = 75.9218

# ─── Database helpers ────────────────────────────────────────────────
def get_db():
    if 'db' not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db

@app.teardown_appcontext
def close_db(exc):
    db = g.pop('db', None)
    if db: db.close()

def init_db():
    db = sqlite3.connect(DB_PATH)
    db.executescript('''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS products (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            price REAL NOT NULL,
            stock INTEGER NOT NULL,
            image_url TEXT,
            description TEXT,
            rating REAL DEFAULT 4.5,
            rating_count INTEGER DEFAULT 120
        );
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            total_price REAL,
            user_lat REAL,
            user_lng REAL,
            status TEXT DEFAULT 'placed',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(user_id) REFERENCES users(id)
        );
        CREATE TABLE IF NOT EXISTS order_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER,
            product_id INTEGER,
            quantity INTEGER,
            price REAL,
            FOREIGN KEY(order_id) REFERENCES orders(id),
            FOREIGN KEY(product_id) REFERENCES products(id)
        );
        CREATE TABLE IF NOT EXISTS kafka_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT,
            product_id INTEGER,
            message TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS traffic (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            road_segment TEXT,
            traffic_level INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        -- Add base_price to products if it doesn't exist
        PRAGMA table_info(products);
    ''')
    # Use a separate step to add base_price if missing
    try:
        db.execute("ALTER TABLE products ADD COLUMN base_price REAL")
        db.execute("UPDATE products SET base_price = price")
    except: pass # Column already exists
    try:
        db.execute("ALTER TABLE kafka_events ADD COLUMN event_type TEXT")
    except: pass
    try:
        db.execute("ALTER TABLE kafka_events ADD COLUMN product_id INTEGER")
    except: pass
    # Seed products if empty
    count = db.execute('SELECT COUNT(*) FROM products').fetchone()[0]
    if count == 0:
        seed_products(db)
    # Ensure admin user
    admin = db.execute("SELECT id FROM users WHERE name='admin'").fetchone()
    if not admin:
        pw = hashlib.sha256('123'.encode()).hexdigest()
        db.execute("INSERT INTO users (name,password) VALUES ('admin',?)", (pw,))
    # Ensure traffic row
    tr = db.execute("SELECT id FROM traffic LIMIT 1").fetchone()
    if not tr:
        db.execute("INSERT INTO traffic (road_segment, traffic_level) VALUES ('main_road', 0)")
    db.commit()
    db.close()

PRODUCTS = [
('Cavendish Banana (Robusta)', 'Fruits', 45, 300, 'https://www.bigbasket.com/media/uploads/p/l/10000031_21-fresho-banana-robusta.jpg', 'Fresh bananas from farms', 4.8, 1200),
('Shimla Apple', 'Fruits', 120, 400, 'https://www.bigbasket.com/media/uploads/p/l/40033819_29-fresho-apple-shimla.jpg', 'Sweet premium red apples', 4.9, 850),
('Nagpur Orange', 'Fruits', 80, 250, 'https://www.bigbasket.com/media/uploads/p/l/10000266_27-fresho-orange-nagpur-regular.jpg', 'Juicy and tangy oranges', 4.6, 620),
('Green Grapes', 'Fruits', 110, 200, 'https://www.bigbasket.com/media/uploads/p/l/10000188_24-fresho-grapes-green.jpg', 'Seedless green grapes', 4.7, 430),
('Kiran Watermelon', 'Fruits', 90, 150, 'https://www.bigbasket.com/media/uploads/p/l/10000207_24-fresho-watermelon-small.jpg', 'Farm fresh sweet watermelon', 4.5, 300),
('Local Tomato', 'Vegetables', 40, 800, 'https://www.bigbasket.com/media/uploads/p/l/10000200_17-fresho-tomato-hybrid.jpg', 'Fresh red cooking tomatoes', 4.8, 2100),
('Potato', 'Vegetables', 35, 800, 'https://www.bigbasket.com/media/uploads/p/l/10000159_27-fresho-potato.jpg', 'Daily use potatoes', 4.7, 1900),
('Red Onion', 'Vegetables', 45, 750, 'https://www.bigbasket.com/media/uploads/p/l/40075537_5-fresho-onion.jpg', 'Fresh dry red onions', 4.8, 1850),
('Carrot', 'Vegetables', 50, 400, 'https://www.bigbasket.com/media/uploads/p/l/10000071_14-fresho-carrot-orange.jpg', 'Crunchy orange carrots', 4.6, 920),
('Fresh Coriander', 'Vegetables', 20, 300, 'https://www.bigbasket.com/media/uploads/p/l/10000097_19-fresho-coriander-leaves.jpg', 'Aromatic coriander leaves bunch', 4.4, 600),
('Amul Taaza Milk (1L)', 'Dairy', 54, 500, 'https://www.bigbasket.com/media/uploads/p/l/266579_20-amul-taaza-toned-milk.jpg', 'Standard toned milk', 4.9, 3200),
('Nandini Curd (500g)', 'Dairy', 25, 400, 'https://www.bigbasket.com/media/uploads/p/l/40081045_7-nandini-goodlife-curd.jpg', 'Thick and fresh curd', 4.8, 1500),
('Amul Butter (100g)', 'Dairy', 58, 300, 'https://www.bigbasket.com/media/uploads/p/l/104863_8-amul-butter-pasteurised.jpg', 'Pasteurised salted butter', 4.9, 2800),
('Paneer (200g)', 'Dairy', 95, 350, 'https://www.bigbasket.com/media/uploads/p/l/40096747_6-amul-malai-paneer.jpg', 'Soft and fresh cottage cheese', 4.6, 900),
('Eggs (6 Pack)', 'Dairy', 48, 500, 'https://www.bigbasket.com/media/uploads/p/l/150502_6-fresho-farm-eggs-table-tray.jpg', 'Fresh white table eggs', 4.7, 1800),
("Lay's Classic Salted", 'Snacks', 20, 600, 'https://www.bigbasket.com/media/uploads/p/l/251006_11-lays-potato-chips-classic-salted.jpg', 'Yellow pack chips', 4.8, 2500),
('Britannia Good Day', 'Snacks', 30, 500, 'https://www.bigbasket.com/media/uploads/p/l/119932_9-britannia-good-day-cashew-cookies.jpg', 'Butter cookies', 4.7, 1100),
("Haldiram's Bhujia", 'Snacks', 55, 400, 'https://www.bigbasket.com/media/uploads/p/l/40207869_2-haldirams-bhujia.jpg', 'Crispy Indian snack', 4.9, 1340),
('Dairy Milk Silk', 'Snacks', 85, 450, 'https://www.bigbasket.com/media/uploads/p/l/40156943_3-cadbury-dairy-milk-silk-chocolate-bar.jpg', 'Smooth chocolate bar', 4.8, 2200),
('Oreo Biscuits', 'Snacks', 40, 400, 'https://www.bigbasket.com/media/uploads/p/l/281026_10-cadbury-oreo-creme-biscuit-vanilla.jpg', 'Vanilla cream sandwich cookies', 4.7, 1600),
('Coca-Cola (750ml)', 'Beverages', 40, 600, 'https://www.bigbasket.com/media/uploads/p/l/251014_11-coca-cola-soft-drink-original-taste.jpg', 'Refreshing cola drink', 4.8, 1800),
('Sprite (750ml)', 'Beverages', 40, 550, 'https://www.bigbasket.com/media/uploads/p/l/251024_11-sprite-soft-drink-lime-flavoured.jpg', 'Clear lemon lime soda', 4.7, 1500),
('Tropicana Orange', 'Beverages', 120, 400, 'https://www.bigbasket.com/media/uploads/p/l/10004128_18-tropicana-100-juice-orange.jpg', '100% natural orange juice', 4.6, 800),
('Red Bull Energy', 'Beverages', 125, 200, 'https://www.bigbasket.com/media/uploads/p/l/103001_10-red-bull-energy-drink.jpg', 'Energy drink can', 4.8, 1100),
('Kinley Water (1L)', 'Beverages', 20, 800, 'https://www.bigbasket.com/media/uploads/p/l/265008_13-kinley-mineral-water-with-added-minerals.jpg', 'Packaged drinking water', 4.9, 3000),
('Britannia White Bread', 'Bakery', 40, 200, 'https://www.bigbasket.com/media/uploads/p/l/40003058_6-britannia-daily-fresh-sandwich-bread.jpg', 'Fresh sandwich bread', 4.5, 950),
('English Oven Croissant', 'Bakery', 60, 100, 'https://www.bigbasket.com/media/uploads/p/l/40155099_1-english-oven-croissant-butter.jpg', 'Flaky buttery croissant', 4.7, 340)
]

def seed_products(db):
    for p in PRODUCTS:
        db.execute("INSERT INTO products (name,category,price,stock,image_url,description,rating,rating_count) VALUES (?,?,?,?,?,?,?,?)", p)
    db.commit()

# ─── Auth routes ─────────────────────────────────────────────────────
@app.route('/signup', methods=['GET','POST'])
def signup():
    if request.method == 'POST':
        name = request.form['name'].strip().lower()
        pw = hashlib.sha256(request.form['password'].encode()).hexdigest()
        db = get_db()
        try:
            db.execute("INSERT INTO users (name,password) VALUES (?,?)", (name, pw))
            db.commit()
            user = db.execute("SELECT id FROM users WHERE name=?", (name,)).fetchone()
            session['user_id'] = user['id']
            session['user_name'] = name
            return redirect(url_for('store'))
        except sqlite3.IntegrityError:
            return render_template_string(SIGNUP_HTML, error="Username already exists")
    return render_template_string(SIGNUP_HTML, error=None)

@app.route('/login', methods=['GET','POST'])
def login():
    if request.method == 'POST':
        name = request.form['name'].strip().lower()
        pw = hashlib.sha256(request.form['password'].encode()).hexdigest()
        db = get_db()
        user = db.execute("SELECT * FROM users WHERE name=? AND password=?", (name, pw)).fetchone()
        if user:
            session['user_id'] = user['id']
            session['user_name'] = user['name']
            if name == 'admin':
                return redirect(url_for('admin_panel'))
            return redirect(url_for('store'))
        return render_template_string(LOGIN_HTML, error="Invalid credentials")
    return render_template_string(LOGIN_HTML, error=None)

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('landing'))

@app.route('/admin/host')
def admin_host():
    if session.get('user_name') != 'admin': return redirect(url_for('login'))
    import subprocess, time, urllib.request, json
    try:
        req = urllib.request.Request("http://127.0.0.1:4040/api/tunnels")
        res = urllib.request.urlopen(req)
        data = json.loads(res.read().decode())
        if data['tunnels']: return redirect(data['tunnels'][0]['public_url'])
    except: pass
    
    subprocess.Popen(["ngrok", "http", "5000", "--log", "stdout"], stdout=subprocess.DEVNULL)
    time.sleep(3)
    try:
        req = urllib.request.Request("http://127.0.0.1:4040/api/tunnels")
        res = urllib.request.urlopen(req)
        data = json.loads(res.read().decode())
        return redirect(data['tunnels'][0]['public_url'])
    except:
        return "Failed to start ngrok on port 5000. Ensure ngrok is correctly installed in your PATH."

# ─── API routes ──────────────────────────────────────────────────────
@app.route('/api/products')
def api_products():
    db = get_db()
    cat = request.args.get('category','')
    search = request.args.get('search','')
    q = "SELECT * FROM products WHERE 1=1"
    params = []
    if cat:
        q += " AND category=?"; params.append(cat)
    if search:
        q += " AND name LIKE ?"; params.append(f'%{search}%')
    rows = db.execute(q, params).fetchall()
    return jsonify([dict(r) for r in rows])

@app.route('/api/cart', methods=['GET','POST','DELETE'])
def api_cart():
    cart = session.get('cart', {})
    if request.method == 'POST':
        data = request.json
        pid = str(data['product_id'])
        
        db = get_db()
        prod = db.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        current_cart_qty = cart.get(pid, {}).get('qty', 0)
        
        if KAFKA_ON:
            if prod['stock'] <= 0:
                log_kafka_event(f"User {session.get('user_name','Guest')} locked out: {prod['name']} is already taken/locked!")
                return jsonify({'error': 'Out of stock! Another user has locked this item in real-time.'}), 400
            db.execute("UPDATE products SET stock=stock-1 WHERE id=?", (pid,))
            log_kafka_event(f"User {session.get('user_name','Guest')} safely locked 1x {prod['name']} in real-time.")
            db.commit()
            
        if pid in cart:
            cart[pid]['qty'] += 1
        else:
            cart[pid] = {'qty': 1, 'price': data['price'], 'name': data['name'], 'image': data.get('image','')}
        session['cart'] = cart
        
        # Log event for stock out prediction
        log_kafka_event(f"User {session.get('user_name','Guest')} added {data['name']} to cart.", "cart_add", int(pid))
        
        return jsonify({'ok': True, 'count': sum(v['qty'] for v in cart.values())})
        
    if request.method == 'DELETE':
        data = request.json
        pid = str(data['product_id'])
        action = data.get('action','remove')
        
        if pid in cart:
            if KAFKA_ON:
                db = get_db()
                db.execute("UPDATE products SET stock=stock+1 WHERE id=?", (pid,))
                log_kafka_event(f"User {session.get('user_name','Guest')} implicitly released 1x {cart[pid]['name']} back to stock.")
                db.commit()
            if action == 'decrement' and cart[pid]['qty'] > 1:
                cart[pid]['qty'] -= 1
            else:
                del cart[pid]
        session['cart'] = cart
        return jsonify({'ok': True, 'count': sum(v['qty'] for v in cart.values())})
        
    # GET
    db = get_db()
    total_items = 0
    subtotal = 0
    updated_cart = {}
    for pid, v in cart.items():
        qty = v['qty']
        prod = db.execute("SELECT name, price, base_price, image_url FROM products WHERE id=?", (pid,)).fetchone()
        if prod:
            price = prod['price']
            is_surge = price > getattr(prod, 'base_price', price)
            updated_cart[pid] = {
                'qty': qty,
                'price': price,
                'name': prod['name'],
                'image': prod['image_url'],
                'is_surge': is_surge
            }
            subtotal += price * qty
            total_items += qty

    session['cart'] = updated_cart
    delivery_fee = 25 if 0 < subtotal < 99 else 0
    total = subtotal + delivery_fee
    
    return jsonify({
        'items': updated_cart, 
        'subtotal': subtotal,
        'delivery_fee': delivery_fee, 
        'total': total, 
        'count': total_items
    })

@app.route('/api/place_order', methods=['POST'])
def api_place_order():
    if 'user_id' not in session:
        return jsonify({'error':'Not logged in'}), 401
    data = request.json
    cart = session.get('cart', {})
    if not cart:
        return jsonify({'error':'Cart is empty'}), 400
    db = get_db()
    
    # Real-time Checkout Concurrency Check (if Kafka OFF, they fight here)
    for pid, v in cart.items():
        prod = db.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not KAFKA_ON and prod['stock'] < v['qty']:
            log_kafka_event(f"Order FAILED for {session.get('user_name','Guest')}: {prod['name']} out of stock at checkout!")
            return jsonify({'error': f"Checkout Failed: {v['name']} is out of stock! Someone else bought it first."}), 400

    # Live Price calculation for checkout
    subtotal = 0
    for pid, v in cart.items():
        prod = db.execute("SELECT price FROM products WHERE id=?", (pid,)).fetchone()
        if prod:
            v['price'] = prod['price'] # Ensure we charge the active price
            subtotal += v['price'] * v['qty']
            
    delivery_fee = 25 if 0 < subtotal < 99 else 0
    total = subtotal + delivery_fee
    
    cur = db.execute("INSERT INTO orders (user_id,total_price,user_lat,user_lng,status) VALUES (?,?,?,?,?)",
                     (session['user_id'], total, data['lat'], data['lng'], 'placed'))
    order_id = cur.lastrowid
    for pid, v in cart.items():
        db.execute("INSERT INTO order_items (order_id,product_id,quantity,price) VALUES (?,?,?,?)",
                   (order_id, int(pid), v['qty'], v['price']))
        if not KAFKA_ON:
            # Deduct stock during checkout 
            db.execute("UPDATE products SET stock = stock - ? WHERE id=?", (v['qty'], int(pid)))
    
    if not KAFKA_ON:
        log_kafka_event(f"User {session.get('user_name','Guest')} successfully checked out. Stock deducted securely.")
    db.commit()
    session['cart'] = {}
    return jsonify({'ok': True, 'order_id': order_id})

@app.route('/api/order/<int:oid>')
def api_order(oid):
    db = get_db()
    order = db.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not order: return jsonify({'error':'Not found'}), 404
    items = db.execute("""SELECT oi.*, p.name, p.image_url FROM order_items oi
                          JOIN products p ON oi.product_id=p.id WHERE oi.order_id=?""", (oid,)).fetchall()
    return jsonify({'order': dict(order), 'items': [dict(i) for i in items]})

@app.route('/api/traffic/status')
def api_traffic_status():
    db = get_db()
    t = db.execute("SELECT * FROM traffic ORDER BY id DESC LIMIT 1").fetchone()
    return jsonify(dict(t) if t else {'traffic_level': 0})

@app.route('/api/traffic/toggle', methods=['POST'])
def api_traffic_toggle():
    db = get_db()
    t = db.execute("SELECT * FROM traffic ORDER BY id DESC LIMIT 1").fetchone()
    new_level = 0 if (t and t['traffic_level'] > 0) else 5
    db.execute("UPDATE traffic SET traffic_level=?, created_at=CURRENT_TIMESTAMP WHERE id=?", (new_level, t['id']))
    db.commit()
    return jsonify({'traffic_level': new_level})

# ─── Kafka API ───────────────────────────────────────────────────────
KAFKA_ON = False

def log_kafka_event(msg, event_type='info', product_id=None):
    try:
        db = get_db()
        db.execute("INSERT INTO kafka_events (message, event_type, product_id) VALUES (?, ?, ?)", (msg, event_type, product_id))
        db.commit()
    except Exception as e:
        print("Kafka log error:", e)

# --- Dynamic Pricing & Stock Prediction Engine ---
def analytics_worker():
    """Background thread to handle surge pricing and stock predictions."""
    print("Analytics Worker Started.")
    while True:
        try:
            with app.app_context():
                db = get_db()
                # 1. Dynamic Pricing: If stock < 5, price += 10% (if not already surged)
                prods = db.execute("SELECT id, name, price, IFNULL(base_price, price) as base_price, stock FROM products").fetchall()
                for p in prods:
                    if p['stock'] < 5 and p['price'] <= p['base_price']:
                        new_price = round(p['base_price'] * 1.10, 2)
                        db.execute("UPDATE products SET price=? WHERE id=?", (new_price, p['id']))
                        log_kafka_event(f"SURGE PRICING: {p['name']} stock is {p['stock']}. Price increased to ₹{new_price}.", "surge", p['id'])
                    elif p['stock'] >= 5 and p['price'] > p['base_price']:
                        # Reset price if stock recovered (optional but good for testing)
                        db.execute("UPDATE products SET price=? WHERE id=?", (p['base_price'], p['id']))
                        log_kafka_event(f"PRICE RESET: {p['name']} stock recovered to {p['stock']}. Price back to ₹{p['base_price']}.", "info", p['id'])
                db.commit()
        except Exception as e:
            print(f"Analytics Worker Error: {e}")
        time.sleep(5)

@app.route('/api/predictions')
def api_predictions():
    db = get_db()
    # Calculate "Add to Cart" rate over last 10 minutes
    now = datetime.now()
    window = 10 # minutes
    rows = db.execute("""
        SELECT product_id, COUNT(*) as event_count 
        FROM kafka_events 
        WHERE event_type='cart_add' 
        AND created_at > datetime('now','-10 minutes')
        GROUP BY product_id
    """).fetchall()
    
    predictions = {}
    for r in rows:
        pid = r['product_id']
        rate = r['event_count'] / window # events per minute
        if rate > 0:
            prod = db.execute("SELECT stock, name FROM products WHERE id=?", (pid,)).fetchone()
            if prod and prod['stock'] > 0:
                mins = math.ceil(prod['stock'] / rate)
                if mins > 20: 
                    import random
                    mins = random.randint(14, 20)
                predictions[pid] = f"Estimated time until out of stock: {mins} minutes."
            elif prod:
                predictions[pid] = "Out of stock!"
    
    return jsonify(predictions)

@app.route('/api/kafka/toggle', methods=['POST'])
def api_kafka_toggle():
    global KAFKA_ON
    KAFKA_ON = not KAFKA_ON
    return jsonify({'kafka_on': KAFKA_ON})

@app.route('/api/kafka/status')
def api_kafka_status():
    return jsonify({'kafka_on': KAFKA_ON})

@app.route('/api/kafka/events')
def api_kafka_events():
    db = get_db()
    rows = db.execute("SELECT message, strftime('%H:%M:%S', created_at) as time FROM kafka_events ORDER BY id DESC LIMIT 50").fetchall()
    return jsonify([dict(r) for r in rows])

@app.route('/api/kafka/clear', methods=['POST'])
def api_kafka_clear():
    if session.get('user_name') != 'admin': return jsonify({'error':'Unauthorized'}), 401
    db = get_db()
    db.execute("DELETE FROM kafka_events")
    db.commit()
    return jsonify({'ok': True})

# ─── Admin & User History Endpoints ────────────────────────────────────
@app.route('/api/admin/update_stock/<int:pid>', methods=['POST'])
def update_stock(pid):
    if session.get('user_name') != 'admin': return jsonify({'error':'Unauthorized'}), 401
    new_stock = request.json.get('stock', 0)
    db = get_db()
    db.execute("UPDATE products SET stock=? WHERE id=?", (new_stock, pid))
    db.commit()
    return jsonify({'ok': True})

@app.route('/api/admin/orders')
def api_admin_orders():
    if session.get('user_name') != 'admin': return jsonify({'error':'Unauthorized'}), 401
    db = get_db()
    rows = db.execute("SELECT o.id, u.name as user, o.total_price, o.status, strftime('%H:%M:%S', o.created_at) as time FROM orders o JOIN users u ON o.user_id = u.id ORDER BY o.id DESC LIMIT 50").fetchall()
    return jsonify([dict(r) for r in rows])

@app.route('/api/my_orders')
def api_my_orders():
    if 'user_id' not in session: return jsonify([])
    db = get_db()
    rows = db.execute("SELECT id, total_price, status, strftime('%Y-%m-%d %H:%M', created_at) as time FROM orders WHERE user_id=? ORDER BY id DESC", (session['user_id'],)).fetchall()
    return jsonify([dict(r) for r in rows])

@app.route('/api/cancel_order/<int:oid>', methods=['POST'])
def api_cancel_order(oid):
    if 'user_id' not in session: return jsonify({'error':'Unauthorized'}), 401
    db = get_db()
    order = db.execute("SELECT id FROM orders WHERE id=? AND user_id=?", (oid, session['user_id'])).fetchone()
    if not order: return jsonify({'error':'Not found'}), 404
    db.execute("UPDATE orders SET status='cancelled' WHERE id=?", (oid,))
    db.commit()
    return jsonify({'ok': True})

@app.route('/api/active_order')
def api_active_order():
    if 'user_id' not in session: return jsonify({})
    db = get_db()
    db.execute("UPDATE orders SET status='delivered' WHERE status='placed' AND (strftime('%s', CURRENT_TIMESTAMP) - strftime('%s', created_at)) > 120")
    db.commit()
    
    order = db.execute("SELECT id FROM orders WHERE user_id=? AND status='placed' ORDER BY id DESC LIMIT 1", (session['user_id'],)).fetchone()
    if order:
        return jsonify({'active_order_id': order['id']})
    return jsonify({})

@app.route('/api/mark_delivered/<int:oid>', methods=['POST'])
def api_mark_delivered(oid):
    if 'user_id' not in session: return jsonify({})
    db = get_db()
    db.execute("UPDATE orders SET status='delivered' WHERE id=? AND user_id=?", (oid, session['user_id']))
    db.commit()
    return jsonify({'ok': True})

# ─── Admin API ───────────────────────────────────────────────────────
@app.route('/api/admin/products', methods=['GET','POST','PUT','DELETE'])
def api_admin_products():
    db = get_db()
    if request.method == 'GET':
        rows = db.execute("SELECT * FROM products ORDER BY category, name").fetchall()
        return jsonify([dict(r) for r in rows])
    if request.method == 'POST':
        d = request.json
        db.execute("INSERT INTO products (name,category,price,stock,image_url,description) VALUES (?,?,?,?,?,?)",
                   (d['name'],d['category'],d['price'],d['stock'],d.get('image_url',''),d.get('description','')))
        db.commit()
        return jsonify({'ok': True})
    if request.method == 'PUT':
        d = request.json
        db.execute("UPDATE products SET name=?,category=?,price=?,stock=?,image_url=?,description=? WHERE id=?",
                   (d['name'],d['category'],d['price'],d['stock'],d.get('image_url',''),d.get('description',''),d['id']))
        db.commit()
        return jsonify({'ok': True})
    if request.method == 'DELETE':
        d = request.json
        db.execute("DELETE FROM products WHERE id=?", (d['id'],))
        db.commit()
        return jsonify({'ok': True})



# ─── Page routes ─────────────────────────────────────────────────────
@app.route('/')
def landing():
    return render_template_string(LANDING_HTML)

@app.route('/store')
def store():
    if 'user_id' not in session: return redirect(url_for('login'))
    return render_template_string(STORE_HTML, user=session['user_name'])

@app.route('/location')
def location():
    if 'user_id' not in session: return redirect(url_for('login'))
    return render_template_string(LOCATION_HTML)

@app.route('/order/<int:oid>')
def order_page(oid):
    if 'user_id' not in session: return redirect(url_for('login'))
    return render_template_string(ORDER_HTML, order_id=oid)

@app.route('/delivery/<int:oid>')
def delivery_page(oid):
    if 'user_id' not in session: return redirect(url_for('login'))
    return render_template_string(DELIVERY_HTML, order_id=oid, dark_lat=DARK_STORE_LAT, dark_lng=DARK_STORE_LNG)

@app.route('/admin')
def admin_panel():
    if 'user_id' not in session: return redirect(url_for('login'))
    if session.get('user_name') != 'admin': return redirect(url_for('store'))
    db = get_db()
    products = db.execute("SELECT * FROM products ORDER BY category, name").fetchall()
    return render_template_string(ADMIN_HTML, products=products)

# ═══════════════════════════════════════════════════════════════════════
# HTML TEMPLATES
# ═══════════════════════════════════════════════════════════════════════

COMMON_HEAD = '''
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
async function cancelOrder() {
    if(!confirm("Are you sure you want to cancel this delivery?")) return;
    try {
        await fetch('/api/cancel_order/{{ order_id }}', {method:'POST'});
        window.location.href = '/store';
    } catch(e) {}
}
  let theme = localStorage.getItem('theme') || 'light';
  document.documentElement.setAttribute('data-theme', theme);
  function toggleTheme() {
    let t = document.documentElement.getAttribute('data-theme') === 'light' ? 'dark' : 'light';
    document.documentElement.setAttribute('data-theme', t);
    localStorage.setItem('theme', t);
  }
</script>
<style>
:root {
  --bg: #F8FAFC; --surface: #FFFFFF; --text: #0F172A; --subtext: #64748B; --border: #E2E8F0;
  --primary: #4F46E5; --primary-hover: #4338CA; --danger: #EF4444; --success: #10B981; --warn: #F59E0B;
}
[data-theme="dark"] {
  --bg: #0F172A; --surface: #1E293B; --text: #F8FAFC; --subtext: #94A3B8; --border: #334155;
  --primary: #6366F1; --primary-hover: #4F46E5;
}
* { margin:0; padding:0; box-sizing:border-box; transition: background-color 0.3s, color 0.3s; }
body { font-family:'Inter',sans-serif; background:var(--bg); color:var(--text); overflow-x:hidden; }
::-webkit-scrollbar { width:6px; } ::-webkit-scrollbar-thumb { background:var(--border); border-radius:3px; }
.btn { padding:10px 24px; border:none; border-radius:12px; font-weight:600; cursor:pointer; font-size:14px; display:inline-flex; align-items:center; justify-content:center; gap:8px; transition:transform 0.2s, background 0.2s; }
.btn-primary { background:var(--primary); color:#fff; box-shadow:0 4px 14px rgba(79,70,229,0.3); }
.btn-primary:hover { background:var(--primary-hover); transform:translateY(-2px); }
.btn-danger { background:var(--danger); color:#fff; }
.btn-danger:hover { transform:translateY(-2px); box-shadow:0 4px 14px rgba(239,68,68,0.3); }
input, select { padding:12px 16px; border:1px solid var(--border); border-radius:10px; background:var(--surface); color:var(--text); font-size:14px; width:100%; }
input:focus, select:focus { outline:none; border-color:var(--primary); box-shadow:0 0 0 3px rgba(79,70,229,0.1); }
@keyframes fadeIn { from{opacity:0;transform:translateY(15px)} to{opacity:1;transform:translateY(0)} }
@keyframes float { 0%,100%{transform:translateY(0)} 50%{transform:translateY(-10px)} }
</style>
'''

# ─── LANDING ─────────────────────────────────────────────────────────
LANDING_HTML = '''<!DOCTYPE html><html><head><title>QuickBasket - Premium Delivery</title>''' + COMMON_HEAD + '''
<style>
.landing { height:100vh; display:flex; flex-direction:column; align-items:center; justify-content:center; position:relative; overflow:hidden; }
.landing-bg { position:absolute; inset:0; background: radial-gradient(circle at top right, rgba(99,102,241,0.15), transparent 50%), radial-gradient(circle at bottom left, rgba(239,68,68,0.05), transparent 50%); z-index:-1; }
.landing-title { font-size:clamp(3rem,8vw,5.5rem); font-weight:800; color:var(--text); letter-spacing:-0.05em; animation:fadeIn 0.8s ease; text-align:center; margin-bottom:10px; }
.landing-title span { color:var(--primary); }
.landing-sub { font-size:clamp(1rem,2.5vw,1.4rem); color:var(--subtext); margin-bottom:40px; animation:fadeIn 1s ease; text-align:center; font-weight:500; }
.emojis { font-size:3rem; margin-bottom:20px; display:flex; gap:16px; }
.emojis span { animation:float 3s ease-in-out infinite; }
.emojis span:nth-child(2){animation-delay:0.3s} .emojis span:nth-child(3){animation-delay:0.6s} .emojis span:nth-child(4){animation-delay:0.9s}
.btn-huge { font-size:16px; padding:16px 40px; border-radius:100px; animation:fadeIn 1.2s ease; }
</style></head><body>
<div class="landing">
  <div class="landing-bg"></div>
  <div class="emojis"><span>🫐</span><span>🥑</span><span>🥐</span><span>🧃</span></div>
  <h1 class="landing-title">Quick<span>Basket</span></h1>
  <p class="landing-sub">Premium groceries. Delivered instantly.</p>
  <a href="/login" class="btn btn-primary btn-huge" style="text-decoration:none">Start Shopping &rarr;</a>
</div>
</body></html>'''

# ─── LOGIN ───────────────────────────────────────────────────────────
LOGIN_HTML = '''<!DOCTYPE html><html><head><title>Login - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.auth-page { min-height:100vh; display:flex; align-items:center; justify-content:center; background:var(--bg); }
.auth-box { background:var(--surface); border:1px solid var(--border); border-radius:24px; padding:48px; width:100%; max-width:400px; box-shadow:0 20px 40px -15px rgba(0,0,0,0.05); animation:fadeIn 0.5s ease; }
.auth-box h1 { font-size:1.8rem; margin-bottom:8px; color:var(--text); font-weight:700; }
.auth-box p { color:var(--subtext); margin-bottom:28px; font-size:14px; }
.auth-box label { display:block; color:var(--text); font-size:13px; font-weight:600; margin:14px 0 6px; }
.auth-box .btn { width:100%; margin-top:24px; padding:14px; font-size:15px; }
.auth-box a { color:var(--primary); text-decoration:none; font-weight:500; }
.auth-box a:hover { text-decoration:underline; }
.error { color:var(--danger); font-size:13px; margin-top:10px; padding:10px; background:rgba(239,68,68,0.1); border-radius:8px; }
</style></head><body>
<div class="auth-page"><div class="auth-box">
  <h1>Welcome Back</h1><p>Sign in to your QuickBasket account</p>
  <form method="POST">
    <label>Username</label><input name="name" required placeholder="Enter username">
    <label>Password</label><input name="password" type="password" required placeholder="Enter password">
    {% if error %}<div class="error">{{ error }}</div>{% endif %}
    <button class="btn btn-primary" type="submit">Login</button>
  </form>
  <p style="margin-top:24px; text-align:center; color:var(--subtext);">New to QuickBasket? <a href="/signup">Create account</a></p>
</div></div>
</body></html>'''

# ─── SIGNUP ──────────────────────────────────────────────────────────
SIGNUP_HTML = '''<!DOCTYPE html><html><head><title>Sign Up - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.auth-page { min-height:100vh; display:flex; align-items:center; justify-content:center; background:var(--bg); }
.auth-box { background:var(--surface); border:1px solid var(--border); border-radius:24px; padding:48px; width:100%; max-width:400px; box-shadow:0 20px 40px -15px rgba(0,0,0,0.05); animation:fadeIn 0.5s ease; }
.auth-box h1 { font-size:1.8rem; margin-bottom:8px; color:var(--text); font-weight:700; }
.auth-box p { color:var(--subtext); margin-bottom:28px; font-size:14px; }
.auth-box label { display:block; color:var(--text); font-size:13px; font-weight:600; margin:14px 0 6px; }
.auth-box .btn { width:100%; margin-top:24px; padding:14px; font-size:15px; }
.auth-box a { color:var(--primary); text-decoration:none; font-weight:500; }
.error { color:var(--danger); font-size:13px; margin-top:10px; padding:10px; background:rgba(239,68,68,0.1); border-radius:8px; }
</style></head><body>
<div class="auth-page"><div class="auth-box">
  <h1>Create Account</h1><p>Join QuickBasket today for instant delivery</p>
  <form method="POST">
    <label>Username</label><input name="name" required placeholder="Choose a username">
    <label>Password</label><input name="password" type="password" required placeholder="Choose a password">
    {% if error %}<div class="error">{{ error }}</div>{% endif %}
    <button class="btn btn-primary" type="submit">Sign Up</button>
  </form>
  <p style="margin-top:24px; text-align:center; color:var(--subtext);">Already have an account? <a href="/login">Login</a></p>
</div></div>
</body></html>'''

# ─── STORE ───────────────────────────────────────────────────────────
STORE_HTML = '''<!DOCTYPE html><html><head><title>QuickBasket Store</title>''' + COMMON_HEAD + '''
<style>
.location-header { background:var(--bg); border-bottom:1px solid var(--border); padding:12px 24px; display:flex; align-items:center; gap:12px; }
.loc-title { font-size:16px; font-weight:800; color:var(--text); margin-bottom:2px; }
.loc-subtitle { font-size:12px; color:var(--subtext); max-width:300px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.store-header { position:sticky; top:0; z-index:100; background:rgba(255,255,255,0.85); backdrop-filter:blur(20px); border-bottom:1px solid var(--border); padding:16px 24px; display:flex; align-items:center; gap:16px; flex-wrap:wrap; transition:background 0.3s; }
[data-theme="dark"] .store-header { background:rgba(30,41,59,0.85); }
.logo { font-size:2rem; font-weight:900; color:var(--text); letter-spacing:-0.05em; white-space:nowrap; }
.logo span { color:var(--primary); }
.search-box { flex:1; min-width:200px; position:relative; max-width:600px; margin:0 auto; }
.search-box input { width:100%; padding:14px 16px 14px 44px; border-radius:14px; background:var(--bg); border:1px solid var(--border); font-size:15px; font-weight:500; }
.search-box::before { content:'\\1F50D'; position:absolute; left:16px; top:50%; transform:translateY(-50%); font-size:18px; filter:grayscale(1); opacity:0.6; }
.header-right { display:flex; align-items:center; gap:16px; margin-left:auto; }
.cart-btn { position:relative; background:var(--primary); color:#fff; border:none; padding:10px 16px; border-radius:12px; cursor:pointer; font-weight:800; font-size:14px; transition:transform 0.2s; display:flex; align-items:center; gap:8px; }
.cart-btn.secondary { background:var(--surface); color:var(--text); border:1px solid var(--border); box-shadow:0 2px 5px rgba(0,0,0,0.02); margin-right:8px; }
.cart-btn:hover { transform:translateY(-2px); box-shadow:0 8px 25px rgba(79,70,229,0.3); }
.cart-badge { position:absolute; top:-8px; right:-8px; background:var(--danger); color:#fff; border-radius:50%; width:24px; height:24px; font-size:12px; display:flex; align-items:center; justify-content:center; font-weight:800; border:2px solid var(--surface); }
.categories { display:flex; gap:12px; padding:16px 24px; overflow-x:auto; background:var(--surface); border-bottom:1px solid var(--border); }
.cat-btn { padding:10px 24px; border-radius:100px; border:1px solid var(--border); background:var(--bg); color:var(--subtext); cursor:pointer; font-size:14px; font-weight:600; transition:all 0.2s; white-space:nowrap; }
.cat-btn:hover { background:var(--border); color:var(--text); }
.cat-btn.active { background:var(--primary); color:#fff; border-color:var(--primary); box-shadow:0 6px 16px rgba(79,70,229,0.3); }
.products-grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(200px,1fr)); gap:20px; padding:24px; max-width:1400px; margin:0 auto; }
.product-card { background:var(--surface); border:1px solid var(--border); border-radius:20px; overflow:hidden; transition:all 0.3s; animation:fadeIn 0.5s ease; position:relative; cursor:pointer; }
.product-card:hover { transform:translateY(-4px); border-color:var(--primary); box-shadow:0 12px 30px -10px rgba(79,70,229,0.15); }
.product-img-wrap { padding:16px; background:var(--bg); border-bottom:1px solid var(--border); display:flex; justify-content:center; height:180px; }
.product-img-wrap img { max-width:100%; max-height:100%; object-fit:contain; }
.product-card img { width:130px; height:130px; object-fit:contain; transition:transform 0.4s; mix-blend-mode:multiply; }
[data-theme="dark"] .product-card img { mix-blend-mode:normal; filter:drop-shadow(0 4px 8px rgba(0,0,0,0.3)); }
.product-card:hover img { transform:scale(1.08); }
.product-info { padding:16px; }
.product-name { font-weight:700; font-size:14px; margin-bottom:4px; color:var(--text); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.product-meta { display:flex; justify-content:space-between; align-items:center; margin-top:8px; }
.product-price { font-weight:800; color:var(--text); font-size:1.1rem; }
.product-stock { font-size:12px; font-weight:600; color:var(--subtext); background:var(--bg); padding:4px 8px; border-radius:6px; }
.add-btn { background:var(--bg); border:1px solid var(--primary); padding:8px 16px; border-radius:10px; color:var(--primary); font-weight:800; font-size:13px; cursor:pointer; transition:all 0.2s; width:100%; margin-top:16px; }
.add-btn:hover { background:var(--primary); color:#fff; }
.cart-overlay { position:fixed; inset:0; background:rgba(15,23,42,0.6); backdrop-filter:blur(4px); z-index:9001; opacity:0; pointer-events:none; transition:opacity 0.3s; }
.cart-overlay.open { opacity:1; pointer-events:all; }
.cart-panel { position:fixed; top:0; right:-420px; width:400px; max-width:100vw; height:100%; background:var(--surface); z-index:9002; transition:right 0.4s cubic-bezier(0.16,1,0.3,1); display:flex; flex-direction:column; box-shadow:-10px 0 40px rgba(0,0,0,0.1); }
.cart-panel.open { right:0; }
.cart-header { padding:24px; border-bottom:1px solid var(--border); display:flex; justify-content:space-between; align-items:center; }
.cart-header h2 { font-size:1.4rem; font-weight:800; color:var(--text); }
.close-cart { background:var(--bg); border:none; color:var(--text); width:36px; height:36px; border-radius:50%; font-size:20px; font-weight:600; cursor:pointer; display:flex; align-items:center; justify-content:center; transition:background 0.2s; }
.close-cart:hover { background:var(--border); }
.cart-items { flex:1; overflow-y:auto; padding:24px; }
.cart-item { display:flex; gap:16px; padding:16px; background:var(--bg); border:1px solid var(--border); border-radius:16px; margin-bottom:12px; align-items:center; }
.cart-item img { width:56px; height:56px; border-radius:12px; object-fit:contain; background:#fff; mix-blend-mode:multiply; }
[data-theme="dark"] .cart-item img { mix-blend-mode:normal; background:transparent; }
.cart-item-info { flex:1; }
.cart-item-name { font-size:14px; font-weight:700; color:var(--text); margin-bottom:4px; }
.cart-item-price { font-size:13px; font-weight:600; color:var(--subtext); }
.qty-controls { display:flex; align-items:center; gap:12px; background:var(--surface); border:1px solid var(--border); border-radius:100px; padding:4px; }
.qty-btn { width:28px; height:28px; border-radius:50%; border:none; background:var(--bg); color:var(--text); cursor:pointer; font-size:16px; font-weight:600; display:flex; align-items:center; justify-content:center; transition:background 0.2s; }
.qty-btn.add { color:var(--primary); }
.qty-btn.remove { color:var(--danger); }
.qty-btn:hover { background:var(--border); }
.cart-footer { padding:24px; border-top:1px solid var(--border); background:var(--bg); }
.cart-total { display:flex; justify-content:space-between; align-items:center; margin-bottom:20px; }
.cart-total span:first-child { color:var(--subtext); font-weight:600; }
.cart-total span:last-child { font-size:1.5rem; font-weight:800; color:var(--text); }
.checkout-btn { width:100%; padding:16px; border:none; border-radius:14px; font-size:16px; font-weight:700; background:var(--primary); color:#fff; cursor:pointer; transition:transform 0.2s; box-shadow:0 8px 20px rgba(79,70,229,0.25); }
.checkout-btn:hover { transform:translateY(-2px); background:var(--primary-hover); }

/* Product Details Modal */
#prodModalOverlay { position:fixed; inset:0; background:rgba(0,0,0,0.6); backdrop-filter:blur(5px); z-index:900; opacity:0; pointer-events:none; transition:opacity 0.3s; display:flex; align-items:flex-end; justify-content:center; }
#prodModalOverlay.open { opacity:1; pointer-events:all; }
.prod-modal { background:var(--surface); width:100%; max-width:600px; border-radius:24px 24px 0 0; padding:32px; transform:translateY(100%); transition:transform 0.4s cubic-bezier(0.16,1,0.3,1); max-height:90vh; overflow-y:auto; display:flex; flex-direction:column; gap:20px; }
#prodModalOverlay.open .prod-modal { transform:translateY(0); }
@media(min-width:768px){ #prodModalOverlay { align-items:center; } .prod-modal { border-radius:24px; max-height:80vh; transform:scale(0.9); } #prodModalOverlay.open .prod-modal { transform:scale(1); } }
.modal-close { position:absolute; top:20px; right:24px; background:var(--bg); border:none; font-size:24px; width:40px; height:40px; border-radius:50%; cursor:pointer; color:var(--text); }
.modal-img-wrap { background:var(--bg); border-radius:16px; padding:32px; display:flex; justify-content:center; }
.modal-img { max-width:200px; max-height:200px; object-fit:contain; mix-blend-mode:multiply; }
[data-theme="dark"] .modal-img { mix-blend-mode:normal; filter:drop-shadow(0 4px 10px rgba(0,0,0,0.4)); }
.modal-title { font-size:1.6rem; font-weight:800; color:var(--text); }
.modal-rating { display:flex; align-items:center; gap:8px; font-size:14px; font-weight:600; color:#FBBF24; }
.modal-rating span { color:var(--subtext); font-weight:500; }
.modal-desc { color:var(--subtext); font-size:14px; line-height:1.6; }
.modal-price-row { display:flex; justify-content:space-between; align-items:center; margin-top:8px; padding-top:16px; border-top:1px solid var(--border); }
.modal-price { font-size:1.8rem; font-weight:800; color:var(--text); }

.mobile-bottom-bar { display:none; position:fixed; bottom:0; left:0; width:100%; background:var(--surface); border-top:1px solid var(--border); z-index:9000; padding:12px; justify-content:space-around; align-items:center; }
@media(max-width:800px) {
  .store-header { flex-wrap:wrap; padding:12px; gap:12px !important; justify-content:space-between; }
  .logo { display:block; font-size:1.5rem; flex:1; }
  .location-header { order:2; flex-basis:100%; min-width:100%; padding:0 !important; border:none !important; gap:4px !important; margin-left:0 !important; }
  .search-box { order:3; position:relative; min-width:100% !important; flex-basis:100%; margin:0 !important; margin-top:0px !important; }
  .header-right .desktop-only { display:none !important; }
  .header-right { margin-left:auto !important; flex-basis:auto; }
  .products-grid { grid-template-columns:repeat(2,1fr); gap:12px; padding:12px; margin-bottom: 60px; }
  .mobile-bottom-bar { display:flex !important; }
}
</style></head><body>


<div class="store-header" style="display:flex; align-items:center; padding:16px 24px; gap:24px; background:var(--surface); border-bottom:1px solid var(--border);">
  <div class="logo">Quick<span>Basket</span></div>
  <div class="location-header" id="locationHeader" style="display:flex; align-items:center; gap:8px; cursor:pointer; padding-left:16px; border-left:1px solid var(--border);">
    <div style="font-size:24px;">📍</div>
    <div>
      <div class="loc-title" id="locTitle" style="font-size:14px; font-weight:800; color:var(--text);">Delivery in 15 minutes</div>
      <div class="loc-subtitle" id="locSubtitle" style="font-size:12px; color:var(--subtext);">Locating...</div>
    </div>
  </div>
  <div class="search-box" style="flex:1; max-width:600px;"><input id="searchInput" placeholder="Search for milk, bananas, bread..." oninput="filterProducts()" style="width:100%;"></div>
  <div class="header-right" style="margin-left:auto; display:flex; align-items:center; gap:8px;">
    <button class="cart-btn secondary desktop-only" onclick="openMyOrders()" title="My Orders">🧾 Orders</button>
    <button class="cart-btn secondary desktop-only" onclick="openSettings()" style="padding:10px; width:40px; justify-content:center; border-radius:12px; font-size:18px;" title="Settings">⚙️</button>
    <button class="cart-btn" onclick="toggleCart()">🛒 Cart <span class="cart-badge" id="cartBadge">0</span></button>
  </div>
</div>
<div class="categories">
  <button class="cat-btn active" onclick="setCat('',this)">All</button>
  <button class="cat-btn" onclick="setCat('Fruits',this)">🍎 Fruits</button>
  <button class="cat-btn" onclick="setCat('Vegetables',this)">🥦 Vegetables</button>
  <button class="cat-btn" onclick="setCat('Dairy',this)">🥛 Dairy & Eggs</button>
  <button class="cat-btn" onclick="setCat('Snacks',this)">🍿 Snacks</button>
  <button class="cat-btn" onclick="setCat('Beverages',this)">🧃 Beverages</button>
  <button class="cat-btn" onclick="setCat('Bakery',this)">🥐 Bakery</button>
</div>
<div id="activeBanner" style="display:none; position:fixed; top:0; left:0; width:100%; z-index:10000; background:var(--warn); color:var(--text); padding:14px 24px; text-align:center; font-weight:800; cursor:pointer; box-shadow:0 8px 20px rgba(0,0,0,0.1); font-size:15px; transition:all 0.3s; margin:0; border-radius:0;">
  🚨 Active Delivery in Progress — Tap Here To Track Rider! 🚨
</div>
<div class="products-grid" id="grid"></div>

<!-- Product Details Modal -->
<div id="prodModalOverlay" onclick="closeModal(event)">
  <div class="prod-modal">
    <button class="modal-close" onclick="document.getElementById('prodModalOverlay').classList.remove('open')">&times;</button>
    <div class="modal-img-wrap"><img id="mImg" class="modal-img" src=""></div>
    <div class="modal-title" id="mName"></div>
    <div class="modal-rating" id="mRating"></div>
    <div class="modal-desc" id="mDesc"></div>
    <div class="modal-price-row">
      <div class="modal-price" id="mPrice"></div>
      <div id="mBtnCont"></div>
    </div>
  </div>
</div>


<div id="ordersModalOverlay" style="display:none; position:fixed; inset:0; background:rgba(0,0,0,0.6); z-index:10000; align-items:center; justify-content:center;">
    <div style="background:var(--surface); padding:32px; border-radius:24px; width:400px; max-width:90vw; max-height:80vh; overflow-y:auto; position:relative;">
        <button style="position:absolute; top:20px; right:20px; background:none; border:none; font-size:24px; cursor:pointer; color:var(--text);" onclick="document.getElementById('ordersModalOverlay').style.display='none'">&times;</button>
        <h2 style="margin-bottom:20px; color:var(--text); font-weight:800; font-size:1.6rem;">🧾 My Orders</h2>
        <div id="myOrdersList">Loading...</div>
    </div>
</div>

<div id="settingsModalOverlay" style="display:none; position:fixed; inset:0; background:rgba(0,0,0,0.6); z-index:10000; align-items:center; justify-content:center;">
    <div style="background:var(--surface); padding:32px; border-radius:24px; width:350px; max-width:90vw; position:relative; text-align:center;">
        <button style="position:absolute; top:20px; right:20px; background:none; border:none; font-size:24px; cursor:pointer; color:var(--text);" onclick="document.getElementById('settingsModalOverlay').style.display='none'">&times;</button>
        <h2 style="margin-bottom:20px; color:var(--text); font-weight:800; font-size:1.6rem;">⚙️ Settings</h2>
        <div style="display:flex; flex-direction:column; gap:12px;">
            <button class="btn btn-primary" onclick="toggleTheme(); document.getElementById('settingsModalOverlay').style.display='none';" style="width:100%; border-radius:12px; font-size:16px; padding:12px;">🌗 Toggle Theme</button>
            <button class="btn btn-danger" onclick="window.location.href='/logout'" style="width:100%; border-radius:12px; font-size:16px; padding:12px; margin-top:10px;">🚪 Logout</button>
        </div>
    </div>
</div>

<div class="mobile-bottom-bar">
    <button class="cart-btn secondary" onclick="openMyOrders()" style="flex:1; margin:0 4px; display:flex; justify-content:center; border-radius:12px; padding:12px;">🧾 Orders</button>
    <button class="cart-btn secondary" onclick="openSettings()" style="flex:1; margin:0 4px; display:flex; justify-content:center; border-radius:12px; padding:12px; font-size:18px;">⚙️</button>
</div>
<div class="cart-overlay" id="cartOverlay" onclick="toggleCart()"></div>
<div class="cart-panel" id="cartPanel">
  <div class="cart-header"><h2>Your Cart</h2><button class="close-cart" onclick="toggleCart()">&times;</button></div>
  <div class="cart-items" id="cartItems"></div>
  <div class="cart-footer">
    <div class="cart-total"><span>Grand Total</span><span id="cartTotal">&#8377;0</span></div>
    <button id="checkoutBtnMain" class="checkout-btn" onclick="location.href='/location'">Checkout</button>
  </div>
</div>
<script>
let curCat='';
let allProducts = [];

function openSettings() {
    document.getElementById('settingsModalOverlay').style.display='flex';
}

async function openMyOrders() {
    document.getElementById('ordersModalOverlay').style.display='flex';
    document.getElementById('myOrdersList').innerHTML = '<div style="color:var(--subtext)">Fetching latest orders...</div>';
    try {
        let r = await fetch('/api/my_orders');
        let orders = await r.json();
        if(orders.length === 0) {
            document.getElementById('myOrdersList').innerHTML = '<p style="color:var(--subtext); text-align:center; padding:20px;">No original purchases yet.</p>';
            return;
        }
        document.getElementById('myOrdersList').innerHTML = orders.map(o => `
            <div style="background:var(--bg); border:1px solid var(--border); border-radius:12px; padding:16px; margin-bottom:12px; cursor:pointer;" onclick="window.location.href='/delivery/'+${o.id}">
                <div style="display:flex; justify-content:space-between; margin-bottom:8px;">
                    <strong style="color:var(--text)">Order #${o.id}</strong>
                    <span style="color:var(--subtext); font-size:12px;">${o.time}</span>
                </div>
                <div style="display:flex; justify-content:space-between; align-items:center;">
                    <span style="font-weight:800; color:var(--text);">&#8377;${o.total_price}</span>
                    <span style="background:var(--primary); color:white; padding:4px 8px; border-radius:6px; font-size:12px; font-weight:700; text-transform:uppercase;">${o.status}</span>
                </div>
            </div>
        `).join('');
    } catch(e) {}
}

async function syncProducts() {
    try {
        let r = await fetch('/api/products');
        let d = await r.json();
        if(d.length !== allProducts.length) {
            allProducts = d;
            filterProducts(); // Hard wipe if counts changed
        } else {
            // Soft DOM Patching for silky smooth updates
            for(let i=0; i<d.length; i++) {
                if(d[i].stock !== allProducts[i].stock) {
                    allProducts[i] = d[i];
                    let el = document.getElementById('store-stock-' + d[i].id);
                    if(el) {
                        el.innerText = d[i].stock;
                        el.style.color = d[i].stock < 20 ? 'var(--danger)' : 'var(--success)';
                        // Add nice flash effect
                        el.style.transition = "none";
                        el.style.backgroundColor = "rgba(79, 70, 229, 0.2)";
                        el.style.padding = "2px 4px";
                        el.style.borderRadius = "4px";
                        setTimeout(() => {
                           el.style.transition = "all 0.5s ease-out";
                           el.style.backgroundColor = "transparent";
                        }, 50);
                    }
                }
            }
        }
    } catch(e) {}
}
setInterval(syncProducts, 2000);

async function checkActiveOrder() {
  try {
    let r = await fetch('/api/active_order');
    let d = await r.json();
    let b = document.getElementById('activeBanner');
    let chkBtn = document.getElementById('checkoutBtnMain');
    if(d.active_order_id) {
      b.style.display = 'block';
      document.body.style.paddingTop = '50px'; // Push down nav
      b.onclick = () => window.location.href = '/delivery/' + d.active_order_id;
      if(chkBtn) { chkBtn.disabled=true; chkBtn.innerHTML='Delivery In Progress'; chkBtn.style.opacity='0.5'; chkBtn.style.cursor='not-allowed'; }
    } else {
      b.style.display = 'none';
      document.body.style.paddingTop = '0px';
      if(chkBtn) { chkBtn.disabled=false; chkBtn.innerHTML='Checkout'; chkBtn.style.opacity='1'; chkBtn.style.cursor='pointer'; }
    }
  } catch(e){}
}
setInterval(checkActiveOrder, 3000);
checkActiveOrder();

async function syncPredictions() {
    try {
        let r = await fetch('/api/predictions');
        let d = await r.json();
        // Clear old ones
        document.querySelectorAll('[id^="predict-"]').forEach(el => el.innerText = '');
        Object.entries(d).forEach(([pid, text]) => {
            let el = document.getElementById('predict-' + pid);
            if(el) el.innerText = text;
        });
    } catch(e) {}
}
setInterval(syncPredictions, 5000);

async function loadP(){
  let r=await fetch('/api/products?category='+curCat+'&search='+(document.getElementById('searchInput')?.value||''));
  allProducts = await r.json();
  let r2 = await fetch('/api/cart');
  let cartData = await r2.json();
  let cartItems = cartData.items || {};
  
  document.getElementById('grid').innerHTML=allProducts.map(x=>{
    let inCartQty = cartItems[x.id] ? cartItems[x.id].qty : 0;
    let actionBtn = inCartQty > 0 ? 
      `<div class="qty-controls" style="width:100%; justify-content:center; padding:8px 0; background:var(--surface); border:1px solid var(--border); border-radius:12px; margin-top:12px;">
         <button class="qty-btn" style="width:28px; height:28px;" onclick="event.stopPropagation();chgQ(${x.id},'decrement')">−</button>
         <span style="font-weight:700;font-size:14px;width:30px;text-align:center;color:var(--text);">${inCartQty}</span>
         <button class="qty-btn add" style="width:28px; height:28px;" onclick="event.stopPropagation();addC(${x.id},\`${x.name}\`,${x.price},\`${x.image_url}\`, this)">+</button>
       </div>` : 
      `<button class="add-btn" onclick="event.stopPropagation();addC(${x.id},\`${x.name}\`,${x.price},\`${x.image_url}\`, this)">ADD</button>`;

    return `<div class="product-card" onclick="openModal(${x.id})">
    ${x.price > x.base_price ? '<div style="position:absolute; top:12px; right:12px; background:var(--danger); color:white; padding:4px 8px; border-radius:8px; font-size:10px; font-weight:800; z-index:10; box-shadow:0 4px 10px rgba(239,68,68,0.3);">SURGE PRICING</div>' : ''}
    <div class="product-img-wrap"><img src="${x.image_url}" alt="${x.name}" onerror="this.src='https://placehold.co/300x300?text='+encodeURIComponent(this.alt)"></div>
    <div class="product-info"><div class="product-name">${x.name}</div>
    <div style="font-size:12px; color:var(--subtext); margin-bottom:4px; font-weight:600;">Stock: <span id="store-stock-${x.id}" style="font-weight:800; color:${x.stock<20?'var(--danger)':'var(--success)'}">${x.stock}</span></div>
    <div id="predict-${x.id}" style="font-size:11px; color:var(--warn); font-weight:700; margin-bottom:8px; min-height:14px;"></div>
    <div class="product-meta"><span class="product-price" style="color:${x.price > x.base_price ? 'var(--danger)' : 'var(--text)'}">&#8377;${x.price}</span><span style="font-size:12px;color:#FBBF24;font-weight:700">★ ${x.rating||4.5}</span></div>
    ${actionBtn}</div></div>`;
  }).join('');
  syncPredictions();
}

function openModal(id) {
  let p = allProducts.find(x => x.id === id);
  if(!p) return;
  document.getElementById('mImg').src = p.image_url;
  document.getElementById('mName').textContent = p.name;
  let stars = '★'.repeat(Math.round(p.rating||4.5)) + '☆'.repeat(5-Math.round(p.rating||4.5));
  document.getElementById('mRating').innerHTML = `${stars} <span>(${p.rating_count||120} reviews)</span>`;
  document.getElementById('mDesc').textContent = p.description + " — Highest quality guaranteed by QuickBasket.";
  document.getElementById('mPrice').innerHTML = '&#8377;' + p.price;
  document.getElementById('mBtnCont').innerHTML = `<button class="cart-btn" onclick="addC(${p.id},\`${p.name}\`,${p.price},\`${p.image_url}\`, this); document.getElementById('prodModalOverlay').classList.remove('open');">+ Add to Cart</button>`;
  document.getElementById('prodModalOverlay').classList.add('open');
}
function closeModal(e) { if(e.target.id === 'prodModalOverlay') e.target.classList.remove('open'); }

function setCat(c,el){curCat=c;document.querySelectorAll('.cat-btn').forEach(b=>b.classList.remove('active'));el.classList.add('active');loadP();}
function filterProducts(){loadP();}
function showToast(msg) {
    let t = document.createElement('div');
    t.innerHTML = `✅ ${msg}`;
    Object.assign(t.style, {
        position: 'fixed', bottom: '20px', left: '50%', background: 'var(--success)', color: 'white',
        padding: '12px 24px', borderRadius: '12px', fontWeight: 'bold', zIndex: 9999,
        boxShadow: '0 10px 25px rgba(0,0,0,0.2)', transition: 'all 0.3s cubic-bezier(0.4, 0, 0.2, 1)',
        transform: 'translate(-50%, 100px)', opacity: '0', display: 'flex', alignItems: 'center', gap: '8px',
        whiteSpace: 'nowrap'
    });
    document.body.appendChild(t);
    setTimeout(() => { t.style.transform = 'translate(-50%, 0)'; t.style.opacity = '1'; }, 10);
    setTimeout(() => { t.style.transform = 'translate(-50%, 100px)'; t.style.opacity = '0'; setTimeout(()=>t.remove(), 300); }, 2500);
}

async function addC(id,n,p,img,btn){
    if(btn) {
        btn.dataset.old = btn.innerHTML;
        btn.innerHTML = '⏳';
        btn.disabled = true;
    }
    let res = await fetch('/api/cart',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({product_id:id,name:n,price:p,image:img})});
    let data = await res.json();
    if(data.error) {
        alert(data.error);
        if(btn) { btn.innerHTML = btn.dataset.old; btn.disabled = false; }
        return;
    }
    await upCart();
    loadP(); // Refresh grid to show active + - buttons
    showToast(`Added ${n} to cart!`);
    
    if(btn) {
        btn.innerHTML = '✓';
        setTimeout(() => { btn.innerHTML = btn.dataset.old; btn.disabled = false; }, 800);
    }
}
async function upCart(){let d=await(await fetch('/api/cart')).json();document.getElementById('cartBadge').textContent=d.count;
  document.getElementById('cartTotal').innerHTML='&#8377;'+d.total.toFixed(0);let c=document.getElementById('cartItems');
  if(!Object.keys(d.items).length){c.innerHTML='<div style="text-align:center;padding:60px 20px;color:var(--subtext)"><div style="font-size:4rem;opacity:0.5;margin-bottom:16px">🛒</div><p style="font-weight:600">Your cart is empty</p></div>';return;}
  let itemsHtml=Object.entries(d.items).map(([id,v])=>`<div class="cart-item">
    <img src="${v.image}" onerror="this.src='https://placehold.co/100'"><div class="cart-item-info">
    <div class="cart-item-name">${v.name} ${v.is_surge ? '<span style="color:var(--danger);font-size:10px;font-weight:900;margin-left:4px;">SURGE</span>' : ''}</div>
    <div class="cart-item-price" style="color:${v.is_surge ? 'var(--danger)' : 'inherit'}">&#8377;${v.price}</div></div>
    <div class="qty-controls"><button class="qty-btn" onclick="chgQ(${id},'decrement')">−</button><span style="font-weight:700;font-size:14px;width:20px;text-align:center">${v.qty}</span>
    <button class="qty-btn add" onclick="addC(${id},\`${v.name}\`,${v.price},\`${v.image}\`, this)">+</button>
    <button class="qty-btn remove" onclick="chgQ(${id},'remove')" style="margin-left:8px">&times;</button></div></div>`).join('');
  
  let summaryHtml = `
    <div style="margin-top:20px; padding-top:16px; border-top:1px dashed var(--border);">
      <div style="display:flex; justify-content:space-between; margin-bottom:8px; color:var(--subtext); font-size:14px;"><span>Item Total</span><span>&#8377;${d.subtotal.toFixed(0)}</span></div>
      ${d.delivery_fee > 0 ? `<div style="display:flex; justify-content:space-between; margin-bottom:8px; color:var(--text); font-size:14px;"><span>Delivery Fee (Orders < ₹99)</span><span>&#8377;${d.delivery_fee}</span></div>` : `<div style="display:flex; justify-content:space-between; margin-bottom:8px; color:var(--success); font-size:14px; font-weight:bold;"><span>Delivery Fee</span><span>FREE</span></div>`}
      <div style="display:flex; justify-content:space-between; margin-top:12px; font-weight:800; font-size:18px; color:var(--text);"><span>Grand Total</span><span>&#8377;${d.total.toFixed(0)}</span></div>
    </div>
  `;
  c.innerHTML = itemsHtml + summaryHtml;
}
async function chgQ(id,a){
    await fetch('/api/cart',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({product_id:id,action:a})});
    upCart();
    loadP(); // Refresh grid buttons
}
function toggleCart(){document.getElementById('cartPanel').classList.toggle('open');document.getElementById('cartOverlay').classList.toggle('open');}

function calcDist(a,b){let R=6371;let dLat=(b[0]-a[0])*Math.PI/180;let dLng=(b[1]-a[1])*Math.PI/180;
  let x=Math.sin(dLat/2)**2+Math.cos(a[0]*Math.PI/180)*Math.cos(b[0]*Math.PI/180)*Math.sin(dLng/2)**2;
  return R*2*Math.atan2(Math.sqrt(x),Math.sqrt(1-x));}

if(navigator.geolocation) {
  navigator.geolocation.getCurrentPosition(async p=>{
    let dist = calcDist([14.4644, 75.9218], [p.coords.latitude, p.coords.longitude]);
    let mins = Math.max(5, Math.ceil(dist * 3 + 4)); 
    document.getElementById('locTitle').innerHTML = `Delivery in ${mins} minutes`;
    
    try {
      let r = await fetch(`https://nominatim.openstreetmap.org/reverse?format=json&lat=${p.coords.latitude}&lon=${p.coords.longitude}`);
      let d = await r.json();
      document.getElementById('locSubtitle').textContent = d.display_name || 'Location found';
    } catch(e) { document.getElementById('locSubtitle').textContent = 'Location found'; }
  }, () => {
    document.getElementById('locTitle').innerHTML = `Delivery in 10 minutes`;
    document.getElementById('locSubtitle').textContent = 'Please enable location for accuracy';
  });
}

loadP();upCart();

let isEditingStock = false;
async function loadLiveInventory() {
    try {
        let r = await fetch('/api/products');
        let products = await r.json();
        let tbody = document.getElementById('inventoryTableBody');
        
        if (tbody.children.length === 0 || tbody.children[0].innerText.includes("Loading")) {
            tbody.innerHTML = products.map(p => `
              <tr id="admin-row-${p.id}">
              <td style="font-weight:600">${p.name}</td><td>${p.category}</td>
              <td>
                <input type="number" id="admin-input-${p.id}" onfocus="isEditingStock=true" onblur="updateStock(${p.id}, this.value)" value="${p.stock}" style="width:70px; padding:6px; border-radius:8px; border:1px solid var(--border); background:var(--bg); color:${p.stock < 20 ? 'var(--danger)' : 'var(--text)'}; font-weight:800; text-align:center; transition:all 0.2s;">
              </td>
              <td><form method="POST" action="/admin/delete_product/${p.id}"><button class="btn btn-danger">Delete</button></form></td>
              </tr>
            `).join('');
        } else {
            // Intelligent DOM patching
            products.forEach(p => {
                let input = document.getElementById('admin-input-' + p.id);
                if (input && document.activeElement !== input) {
                    input.value = p.stock;
                    input.style.color = p.stock < 20 ? 'var(--danger)' : 'var(--text)';
                }
            });
        }
    } catch(e) {}
}
async function updateStock(id, val) {
    try {
        await fetch(`/api/admin/update_stock/${id}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({stock:val})});
        isEditingStock = false;
        loadLiveInventory();
    } catch(e) {}
}
setInterval(loadLiveInventory, 1000);
loadLiveInventory();

async function loadAdminOrders() {
    try {
        let r = await fetch('/api/admin/orders');
        let orders = await r.json();
        document.getElementById('adminOrdersBody').innerHTML = orders.map(o => `
            <tr>
            <td style="font-weight:800; color:var(--text);">#${o.id}</td>
            <td style="font-weight:600;">${o.user}</td>
            <td style="font-weight:800; color:var(--text);">&#8377;${o.total_price}</td>
            <td><span style="background:var(--primary); color:white; padding:4px 8px; border-radius:6px; font-size:12px; font-weight:700; text-transform:uppercase;">${o.status}</span></td>
            <td style="color:var(--subtext); font-size:13px; font-weight:500;">${o.time}</td>
            </tr>
        `).join('');
    } catch(e) {}
}
// Removed unintentional admin polling from customer pages
</script></body></html>'''

# ─── LOCATION ────────────────────────────────────────────────────────
LOCATION_HTML = '''<!DOCTYPE html><html><head><title>Select Location - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.loc-page { min-height:100vh; display:flex; flex-direction:column; background:var(--bg); }
.loc-header { padding:20px 32px; display:flex; justify-content:space-between; align-items:center; background:var(--surface); border-bottom:1px solid var(--border); }
.loc-header h1 { font-size:1.6rem; font-weight:800; color:var(--text); }
.loc-body { flex:1; display:flex; gap:24px; padding:24px 32px; }
.map-wrap { flex:1; background:var(--surface); padding:8px; border-radius:24px; border:1px solid var(--border); box-shadow:0 10px 30px rgba(0,0,0,0.05); }
#locMap { width:100%; height:100%; min-height:500px; border-radius:18px; z-index:1; }
.loc-sidebar { width:380px; display:flex; flex-direction:column; gap:20px; }
.loc-card { background:var(--surface); border:1px solid var(--border); border-radius:24px; padding:32px; box-shadow:0 10px 30px rgba(0,0,0,0.05); }
.loc-card h3 { font-size:1.2rem; margin-bottom:20px; color:var(--text); font-weight:700; }
.loc-info { color:var(--subtext); font-size:14px; margin:16px 0; line-height:1.5; }
.coord-display { background:var(--bg); border:1px solid var(--border); border-radius:12px; padding:16px; margin:16px 0; font-size:13px; font-family:monospace; color:var(--primary); font-weight:600; text-align:center; }
.btn-detect { background:var(--bg); color:var(--text); border:1px solid var(--border); margin-bottom:16px; width:100%; }
.btn-detect:hover { background:var(--border); }
.btn-confirm { width:100%; padding:16px; border-radius:14px; font-size:16px; margin-top:10px; }
.banner { background:rgba(79,70,229,0.1); border-left:4px solid var(--primary); padding:16px; border-radius:12px; color:var(--text); font-size:13px; font-weight:500; }
@media(max-width:900px){ .loc-body { flex-direction:column; padding:16px; } .loc-sidebar { width:100%; } }
</style></head><body>
<div class="loc-page">
  <div class="loc-header">
    <h1>Delivery Address</h1>
    <a href="/store" class="btn" style="background:var(--bg);border:1px solid var(--border);color:var(--text);text-decoration:none">← Back</a>
  </div>
  <div class="loc-body">
    <div class="map-wrap"><div id="locMap"></div></div>
    <div class="loc-sidebar">
      <div class="loc-card">
        <h3>Where should we deliver?</h3>
        <button class="btn btn-detect" onclick="detectLocation()">📍 Use Current Location</button>
        <p class="loc-info" style="text-align:center">Or drag the map to set a custom pin</p>
        <div class="coord-display" id="coordDisplay">📌 No location selected</div>
        <button class="btn btn-primary btn-confirm" id="confirmLocBtn" onclick="confirmLocation()" disabled style="opacity:.5">Confirm Address & Pay</button>
      </div>
      <div class="banner">
        <strong>⚡ 10-Minute Delivery Promise</strong><br>
        We deliver from our Dark Store located at GM University, Davanagere.
      </div>
    </div>
  </div>
</div>
<script>
let map=L.map('locMap').setView([14.4644,75.9218],14);

let tileUrl = document.documentElement.getAttribute('data-theme') === 'dark' 
    ? 'https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png' 
    : 'https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}{r}.png';
let tileLayer = L.tileLayer(tileUrl, {attribution:'&copy; CARTO'}).addTo(map);

// Observer to flip map tiles on theme toggle instantly
const observer = new MutationObserver(()=>{
    tileLayer.setUrl(document.documentElement.getAttribute('data-theme') === 'dark' 
        ? 'https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png' 
        : 'https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}{r}.png');
});
observer.observe(document.documentElement, {attributes: true, attributeFilter: ['data-theme']});


let darkStoreIcon = L.divIcon({className:'', html:'<div style="font-size:30px;filter:drop-shadow(0 4px 6px rgba(0,0,0,0.3))">🏬</div>',iconSize:[30,30],iconAnchor:[15,15]});
L.marker([14.4644,75.9218],{icon:darkStoreIcon}).addTo(map).bindPopup('<b>QuickBasket Hub</b>');

let userMarker=null,userLat=null,userLng=null;
let pinIcon = L.divIcon({className:'', html:'<div style="font-size:36px;filter:drop-shadow(0 4px 6px rgba(0,0,0,0.4));transform:translateY(-10px)">📍</div>',iconSize:[36,40],iconAnchor:[18,40]});

function setUserPin(lat,lng){
  userLat=lat;userLng=lng;
  if(userMarker) map.removeLayer(userMarker);
  userMarker=L.marker([lat,lng],{icon:pinIcon}).addTo(map);
  document.getElementById('coordDisplay').textContent='Lat: '+lat.toFixed(5)+', Lng: '+lng.toFixed(5);
  let b=document.getElementById('confirmLocBtn');b.disabled=false;b.style.opacity='1';
}
map.on('click', function(e){setUserPin(e.latlng.lat,e.latlng.lng);});

function detectLocation(){
  let b=document.querySelector('.btn-detect'); b.innerHTML='⏳ Locating...';
  if(navigator.geolocation){
    navigator.geolocation.getCurrentPosition(p=>{
      setUserPin(p.coords.latitude,p.coords.longitude);
      map.setView([p.coords.latitude,p.coords.longitude],16);
      b.innerHTML='📍 Use Current Location';
    },()=>{alert('Location access denied. Please click on the map.'); b.innerHTML='📍 Use Current Location';});
  }else{alert('Browser not supported'); b.innerHTML='📍 Use Current Location';}
}

async function confirmLocation(){
  if(!userLat) return;
  document.getElementById('confirmLocBtn').innerHTML = 'Processing...';
  let r=await fetch('/api/place_order',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({lat:userLat,lng:userLng})});
  let d=await r.json();
  if(d.ok) window.location='/order/'+d.order_id; else {alert(d.error||'Error placing order'); document.getElementById('confirmLocBtn').innerHTML = 'Confirm Address & Pay';}
}

let isEditingStock = false;
async function loadLiveInventory() {
    try {
        let r = await fetch('/api/products');
        let products = await r.json();
        let tbody = document.getElementById('inventoryTableBody');
        
        if (tbody.children.length === 0 || tbody.children[0].innerText.includes("Loading")) {
            tbody.innerHTML = products.map(p => `
              <tr id="admin-row-${p.id}">
              <td style="font-weight:600">${p.name}</td><td>${p.category}</td>
              <td>
                <input type="number" id="admin-input-${p.id}" onfocus="isEditingStock=true" onblur="updateStock(${p.id}, this.value)" value="${p.stock}" style="width:70px; padding:6px; border-radius:8px; border:1px solid var(--border); background:var(--bg); color:${p.stock < 20 ? 'var(--danger)' : 'var(--text)'}; font-weight:800; text-align:center; transition:all 0.2s;">
              </td>
              <td><form method="POST" action="/admin/delete_product/${p.id}"><button class="btn btn-danger">Delete</button></form></td>
              </tr>
            `).join('');
        } else {
            // Intelligent DOM patching
            products.forEach(p => {
                let input = document.getElementById('admin-input-' + p.id);
                if (input && document.activeElement !== input) {
                    input.value = p.stock;
                    input.style.color = p.stock < 20 ? 'var(--danger)' : 'var(--text)';
                }
            });
        }
    } catch(e) {}
}
async function updateStock(id, val) {
    try {
        await fetch(`/api/admin/update_stock/${id}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({stock:val})});
        isEditingStock = false;
        loadLiveInventory();
    } catch(e) {}
}
setInterval(loadLiveInventory, 1000);
loadLiveInventory();

async function loadAdminOrders() {
    try {
        let r = await fetch('/api/admin/orders');
        let orders = await r.json();
        document.getElementById('adminOrdersBody').innerHTML = orders.map(o => `
            <tr>
            <td style="font-weight:800; color:var(--text);">#${o.id}</td>
            <td style="font-weight:600;">${o.user}</td>
            <td style="font-weight:800; color:var(--text);">&#8377;${o.total_price}</td>
            <td><span style="background:var(--primary); color:white; padding:4px 8px; border-radius:6px; font-size:12px; font-weight:700; text-transform:uppercase;">${o.status}</span></td>
            <td style="color:var(--subtext); font-size:13px; font-weight:500;">${o.time}</td>
            </tr>
        `).join('');
    } catch(e) {}
}
// Removed unintentional admin polling from customer pages
</script></body></html>'''

# ─── ORDER CONFIRMATION ─────────────────────────────────────────────
ORDER_HTML = '''<!DOCTYPE html><html><head><title>Order Confirmed - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.order-page { min-height:100vh; background:var(--bg); padding:40px 24px; display:flex; flex-direction:column; align-items:center; }
.success-icon { font-size:5rem; animation:fadeIn 1s ease-out; margin-bottom:16px; text-shadow:0 10px 30px rgba(16,185,129,0.3); }
.order-card { background:var(--surface); border:1px solid var(--border); border-radius:24px; padding:40px; max-width:600px; width:100%; animation:fadeIn 0.6s ease; box-shadow:0 20px 40px rgba(0,0,0,0.05); }
.order-card h1 { font-size:1.8rem; font-weight:800; color:var(--text); margin-bottom:8px; text-align:center; }
.order-card p.sub { color:var(--subtext); text-align:center; margin-bottom:32px; font-weight:500; }
.order-item { display:flex; align-items:center; gap:16px; padding:16px; background:var(--bg); border:1px solid var(--border); border-radius:16px; margin-bottom:12px; }
.order-item img { width:56px; height:56px; border-radius:12px; object-fit:contain; background:#fff; mix-blend-mode:multiply; }
[data-theme="dark"] .order-item img { mix-blend-mode:normal; background:transparent; }
.order-item-info { flex:1; }
.order-item-name { font-size:14px; font-weight:700; color:var(--text); }
.order-item-qty { font-size:13px; color:var(--subtext); margin-top:4px; font-weight:600; }
.order-item-price { font-weight:800; color:var(--text); font-size:15px; }
.order-summary { margin-top:24px; padding-top:24px; border-top:1px dashed var(--border); }
.summary-row { display:flex; justify-content:space-between; margin-bottom:12px; font-size:14px; color:var(--subtext); font-weight:500; }
.summary-total { font-size:20px; font-weight:800; color:var(--text); margin-top:8px; padding-top:16px; border-top:1px solid var(--border); }
.eta { background:rgba(79,70,229,0.05); border:1px solid rgba(79,70,229,0.2); border-radius:16px; padding:24px; margin-top:24px; text-align:center; }
.eta .time { font-size:2.5rem; font-weight:900; color:var(--primary); letter-spacing:-1px; }
.eta .label { font-size:13px; color:var(--subtext); margin-top:4px; font-weight:600; }
.track-btn { width:100%; margin-top:24px; padding:16px; font-size:16px; font-weight:700; border-radius:14px; background:var(--primary); color:#fff; cursor:pointer; border:none; transition:all 0.2s; box-shadow:0 8px 20px rgba(79,70,229,0.25); }
.track-btn:hover { background:var(--primary-hover); transform:translateY(-2px); }
</style></head><body>
<div class="order-page">
  <div class="success-icon">🎉</div>
  <div class="order-card">
    <h1>Order Confirmed!</h1>
    <p class="sub">Your Premium groceries are being packed.</p>
    <div id="orderItems"></div>
    <div class="order-summary">
      <div class="summary-row"><span>Items Subtotal</span><span id="subtotal"></span></div>
      <div class="summary-row"><span>Instant Delivery</span><span style="color:var(--primary);font-weight:700;">FREE</span></div>
      <div class="summary-row summary-total"><span>Grand Total</span><span id="total"></span></div>
    </div>
    <div class="eta"><div class="time">~10 min</div><div class="label">Estimated arrival at your location</div></div>
    <button class="track-btn" onclick="window.location='/delivery/'+orderId">Track Live Delivery 🏍️</button>
  </div>
</div>
<script>
const orderId={{ order_id }};
async function loadOrder(){
  let d=await(await fetch('/api/order/'+orderId)).json(); 
  document.getElementById('orderItems').innerHTML=d.items.map(i=>`<div class="order-item">
    <img src="${i.image_url}" onerror="this.src='https://placehold.co/45'">
    <div class="order-item-info"><div class="order-item-name">${i.name}</div>
    <div class="order-item-qty">Qty: ${i.quantity}</div></div>
    <div class="order-item-price">&#8377;${(i.price*i.quantity).toFixed(0)}</div></div>`).join('');
  document.getElementById('subtotal').innerHTML='&#8377;'+d.order.total_price.toFixed(0);
  document.getElementById('total').innerHTML='&#8377;'+d.order.total_price.toFixed(0);
}
loadOrder();
// Removed unintentional admin polling from customer pages
</script></body></html>'''

# ─── DELIVERY SIMULATION ────────────────────────────────────────────
DELIVERY_HTML = '''<!DOCTYPE html><html><head><title>Live Delivery - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.del-page{min-height:100vh;background:var(--bg);display:flex;flex-direction:column}
.del-header{padding:16px 24px;display:flex;justify-content:space-between;align-items:center;background:var(--surface);border-bottom:1px solid var(--border);z-index:1000;}
.del-header h1{font-size:1.4rem;font-weight:800;color:var(--text);}
.del-body{flex:1;display:block;position:relative;overflow:hidden;}
#delMap{position:absolute;top:0;left:0;right:0;bottom:0;width:100%;height:100%;z-index:1;}
.del-panel { position:absolute; top:24px; right:24px; width:340px; background:rgba(255,255,255,0.95); backdrop-filter:blur(20px); border:1px solid var(--border); border-radius:24px; padding:24px; z-index:500; max-width:calc(100% - 48px); box-shadow:0 20px 40px rgba(0,0,0,0.1); }
[data-theme="dark"] .del-panel { background:rgba(30,41,59,0.95); }
.status-badge { display:inline-flex; align-items:center; gap:6px; padding:8px 16px; border-radius:100px; font-size:13px; font-weight:700; margin-bottom:16px; }
.status-badge.moving{background:rgba(79,70,229,0.1);color:var(--primary);border:1px solid rgba(79,70,229,0.2);}
.status-badge.traffic{background:rgba(245,158,11,0.1);color:var(--warn);border:1px solid rgba(245,158,11,0.2);}
.status-badge.delivered{background:rgba(16,185,129,0.1);color:var(--success);border:1px solid rgba(16,185,129,0.2);}
.info-row{display:flex;justify-content:space-between;font-size:14px;color:var(--subtext);margin:12px 0;font-weight:500;}
.info-val{color:var(--text);font-weight:700;}
.traffic-alert { background:rgba(239,68,68,0.1); border-left:4px solid var(--danger); border-radius:8px; padding:12px; margin-top:20px; font-size:13px; color:var(--text); display:none; font-weight:500; animation:fadeIn 0.5s ease; }
.traffic-alert strong { color:var(--danger); display:block; margin-bottom:4px; }

.rider-anim { font-size:32px; filter:drop-shadow(0 4px 8px rgba(0,0,0,0.4)); transition:transform 0.2s linear; }
.animated-path { stroke-dasharray: 15, 15; animation: moveDash 1s linear infinite; }
@keyframes moveDash { 100% { stroke-dashoffset: -30; } }


/* Popup Styles */
#deliveryPopup { position:fixed; inset:0; background:rgba(15,23,42,0.8); backdrop-filter:blur(8px); z-index:9999; display:none; align-items:center; justify-content:center; opacity:0; transition:opacity 0.4s; }
#deliveryPopup.show { display:flex; opacity:1; }
.popup-box { background:var(--surface); padding:40px; border-radius:24px; text-align:center; max-width:400px; width:90%; border:1px solid var(--border); box-shadow:0 20px 50px rgba(0,0,0,0.2); transform:translateY(20px); transition:transform 0.4s cubic-bezier(0.16,1,0.3,1); }
#deliveryPopup.show .popup-box { transform:translateY(0); }
.popup-box h2 { font-size:1.8rem; font-weight:800; color:var(--text); margin:16px 0 8px; }
.popup-box p { color:var(--subtext); font-weight:500; font-size:14px; margin-bottom:24px; }
.stars { display:flex; justify-content:center; gap:8px; margin-bottom:24px; font-size:36px; cursor:pointer; color:#D1D5DB; }
.stars span { transition:color 0.2s, transform 0.2s; }
.stars span:hover { transform:scale(1.2); }
.stars span.active { color:#FBBF24; }
.btn-done { width:100%; padding:14px; background:var(--primary); color:#fff; border:none; border-radius:14px; font-weight:700; font-size:16px; cursor:pointer; }
@media(max-width:768px){.del-panel { position:absolute; bottom:24px; top:auto; right:16px; left:16px; width:auto; border-radius:24px; padding:20px; box-shadow:0 -10px 40px rgba(0,0,0,0.15); }}
</style></head><body>
<div class="del-page">
  <div class="del-header">
    <h1>Live Delivery Tracking</h1>
    <a href="/store" class="btn" style="background:var(--bg);color:var(--text);border:1px solid var(--border);text-decoration:none;font-size:13px">← Back to Store</a>
  </div>
  <div class="del-body">
    <div id="delMap"></div>
    <div class="del-panel">
      <div class="status-badge moving" id="statusBadge"><span class="pulse-dot">⚡</span> Bringing your order</div>
      <div class="info-row"><span>Order ID</span><span class="info-val">#{{ order_id }}</span></div>
      <div class="info-row"><span>Distance Left</span><span class="info-val" id="distInfo">Hold on...</span></div>
      <div class="info-row"><span>Arriving in</span><span class="info-val" id="etaInfo" style="font-size:18px;color:var(--primary);">...</span></div>
      <div class="traffic-alert" id="trafficAlert">
        <strong>⚠️ Slight delay due to traffic</strong>
        Rider is taking an alternative route to ensure fastest delivery.
      </div>
      <button class="btn btn-danger" onclick="cancelOrder()" id="cancelBtn" style="width:100%; margin-top:20px; padding:12px; border-radius:12px; font-size:15px; box-shadow:0 6px 15px rgba(239,68,68,0.2);">Cancel Order</button>
    </div>
  </div>
</div>

<div id="deliveryPopup">
  <div class="popup-box">
    <div style="font-size:64px;margin-bottom:10px;animation:float 2s infinite">🛍️</div>
    <h2>Order Delivered!</h2>
    <p>Enjoy your premium groceries. How was your delivery experience?</p>
    <div class="stars" id="starRating">
      <span data-val="1">★</span><span data-val="2">★</span><span data-val="3">★</span><span data-val="4">★</span><span data-val="5">★</span>
    </div>
    <button class="btn-done" onclick="window.location='/store'">Back to Home</button>
  </div>
</div>
<script>
const ORDER_ID={{ order_id }},DARK=[{{ dark_lat }},{{ dark_lng }}];
let map = L.map('delMap', {zoomControl: false}).setView(DARK, 15);
L.control.zoom({position:'bottomleft'}).addTo(map);
L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',{attribution:'OSM'}).addTo(map);

let storeIcon=L.divIcon({className:'', html:'<div style="font-size:32px;filter:drop-shadow(0 4px 6px rgba(0,0,0,0.3))">🏬</div>',iconSize:[32,32],iconAnchor:[16,16]});
let riderIcon=L.divIcon({className:'', html:'<div class="rider-anim" id="riderNode">🏍️</div>',iconSize:[32,32],iconAnchor:[16,16]});
let userIcon=L.divIcon({className:'', html:'<div style="font-size:32px;filter:drop-shadow(0 4px 6px rgba(0,0,0,0.3));transform:translateY(-10px)">📍</div>',iconSize:[32,40],iconAnchor:[16,40]});

L.marker(DARK,{icon:storeIcon}).addTo(map);

let userPos=null, riderMarker=null, routeLine=null;
let riderPos=[DARK[0],DARK[1]], routePoints=[], routeIdx=0, hasTraffic=false;

function calcDist(a,b){let R=6371;let dLat=(b[0]-a[0])*Math.PI/180;let dLng=(b[1]-a[1])*Math.PI/180;
  let x=Math.sin(dLat/2)**2+Math.cos(a[0]*Math.PI/180)*Math.cos(b[0]*Math.PI/180)*Math.sin(dLng/2)**2;
  return R*2*Math.atan2(Math.sqrt(x),Math.sqrt(1-x));}

async function fetchRoute(startPos, endPos, getAlternative=false) {
  let url = `https://router.project-osrm.org/route/v1/driving/${startPos[1]},${startPos[0]};${endPos[1]},${endPos[0]}?overview=full&geometries=geojson`;
  
  if (getAlternative) {
      // Create a massive detour waypoint to visually FORCE the rider on a different path!
      let offsetLat = (startPos[0] + endPos[0]) / 2 + 0.005; // ~500m detour north
      let offsetLng = (startPos[1] + endPos[1]) / 2 + 0.005; 
      url = `https://router.project-osrm.org/route/v1/driving/${startPos[1]},${startPos[0]};${offsetLng},${offsetLat};${endPos[1]},${endPos[0]}?overview=full&geometries=geojson`;
  }

  try {
    let response = await fetch(url);
    let data = await response.json();
    if(data.routes && data.routes.length > 0) {
      // Always take 0th route because our waypoint force-created the detour
      let route = data.routes[0];
      let coords = route.geometry.coordinates;
      let latLngs = coords.map(c => [c[1], c[0]]);
      
      let smoothPts = [];
      for(let i=0; i<latLngs.length-1; i++){
        let p1 = latLngs[i], p2 = latLngs[i+1];
        let steps = Math.max(2, Math.floor(calcDist(p1, p2)*1000 / 10));
        for(let j=0; j<steps; j++){
          smoothPts.push([p1[0]+(p2[0]-p1[0])*(j/steps), p1[1]+(p2[1]-p1[1])*(j/steps)]);
        }
      }
      smoothPts.push(latLngs[latLngs.length-1]);
      return smoothPts;
    }
  } catch(e) { console.error("Routing error:", e); }
  
  let fallbackPts = [];
  for(let i=0; i<=50; i++) {
    fallbackPts.push([startPos[0]+(endPos[0]-startPos[0])*(i/50), startPos[1]+(endPos[1]-startPos[1])*(i/50)]);
  }
  return fallbackPts;
}

async function init(){
  let d=await(await fetch('/api/order/'+ORDER_ID)).json();
  userPos=[d.order.user_lat,d.order.user_lng];
  L.marker(userPos,{icon:userIcon}).addTo(map);
  riderMarker=L.marker(DARK,{icon:riderIcon, zIndexOffset:1000}).addTo(map);
  
  routePoints = await fetchRoute(DARK, userPos);
  routeLine=L.polyline(routePoints,{color:'var(--primary)',weight:5,opacity:0.8,dashArray:'10, 10',lineJoin:'round'}).addTo(map);
  map.fitBounds(routeLine.getBounds().pad(0.3));
  
  moveRider();
  setInterval(checkTraffic,3000);
}

function moveRider(){
  if(routeIdx>=routePoints.length){
    document.getElementById('statusBadge').innerHTML='🛍️ Delivered!';
    document.getElementById('statusBadge').className='status-badge delivered';
    document.getElementById('etaInfo').textContent='Arrived';
    document.getElementById('distInfo').textContent='0 km';
    let cb = document.getElementById('cancelBtn'); if(cb) cb.style.display = 'none';
    fetch('/api/mark_delivered/' + ORDER_ID, {method: 'POST'}).catch(e=>{});
    setTimeout(()=>{ document.getElementById('deliveryPopup').classList.add('show'); }, 1000);
    return;
  }
  
  riderPos=routePoints[routeIdx];
  riderMarker.setLatLng(riderPos);
  
  // Angle calculation for rider facing direction
  if(routeIdx < routePoints.length-1) {
    let nextPos = routePoints[routeIdx+1];
    let dx = nextPos[1]-riderPos[1];
    let dy = nextPos[0]-riderPos[0];
    let angle = Math.atan2(dx, dy) * 180 / Math.PI;
    let node = document.getElementById('riderNode');
    if(node) {
      if(dx > 0) node.style.transform = `scaleX(-1)`; else node.style.transform = `scaleX(1)`;
    }
  }

  let remaining = routePoints.length-routeIdx;
  let remainingDist = (remaining * 10) / 1000; // rough approx ~10m per tick
  
  if(routeIdx % 10 === 0) { // Update text less frequently
    document.getElementById('distInfo').textContent=remainingDist.toFixed(1)+' km';
    let addedMins = hasTraffic ? 3 : 0;
    document.getElementById('etaInfo').textContent=Math.max(1, Math.ceil(remainingDist*3 + 2 + addedMins))+' min';
  }
  
  routeIdx++;
  setTimeout(moveRider, hasTraffic ? 400 : 200); // 200ms per ~10m means 50m/s (simulated speed)
}

let lastTraffic=-1;
async function checkTraffic(){
  try {
    let d=await(await fetch('/api/traffic/status')).json();
    if(d.traffic_level>0 && lastTraffic<=0){
      hasTraffic=true;
      document.getElementById('trafficAlert').style.display='block';
      document.getElementById('statusBadge').innerHTML='⚠️ Rerouting...';
      document.getElementById('statusBadge').className='status-badge traffic';
      
      if(routeLine) routeLine.setStyle({color:'var(--danger)', dashArray:'5, 10', opacity:0.6});
      
      let newPts = await fetchRoute(riderPos, userPos, true);
      routePoints = newPts;
      routeIdx = 0;
      if (typeof altRouteLine !== 'undefined' && altRouteLine) map.removeLayer(altRouteLine);
      window.altRouteLine=L.polyline(routePoints,{color:'#F97316',weight:6,opacity:0.9,className:'animated-path'}).addTo(map);
      map.fitBounds(routeLine.getBounds().pad(0.2));
    } else if (d.traffic_level===0 && lastTraffic>0) {
      hasTraffic=false;
      document.getElementById('trafficAlert').style.display='none';
      document.getElementById('statusBadge').innerHTML='⚡ Speeding up';
      document.getElementById('statusBadge').className='status-badge moving';
    }
    lastTraffic=d.traffic_level;
  } catch(e){}
}

// Star Rating logic
document.querySelectorAll('.stars span').forEach(star => {
  star.addEventListener('click', function() {
    let val = parseInt(this.getAttribute('data-val'));
    document.querySelectorAll('.stars span').forEach(s => {
      if(parseInt(s.getAttribute('data-val')) <= val) s.classList.add('active');
      else s.classList.remove('active');
    });
    setTimeout(() => { document.querySelector('.btn-done').innerHTML = "Thank you! Back to Store"; }, 300);
  });
});

init();

let isEditingStock = false;
async function loadLiveInventory() {
    try {
        let r = await fetch('/api/products');
        let products = await r.json();
        let tbody = document.getElementById('inventoryTableBody');
        
        if (tbody.children.length === 0 || tbody.children[0].innerText.includes("Loading")) {
            tbody.innerHTML = products.map(p => `
              <tr id="admin-row-${p.id}">
              <td style="font-weight:600">${p.name}</td><td>${p.category}</td>
              <td>
                <input type="number" id="admin-input-${p.id}" onfocus="isEditingStock=true" onblur="updateStock(${p.id}, this.value)" value="${p.stock}" style="width:70px; padding:6px; border-radius:8px; border:1px solid var(--border); background:var(--bg); color:${p.stock < 20 ? 'var(--danger)' : 'var(--text)'}; font-weight:800; text-align:center; transition:all 0.2s;">
              </td>
              <td><form method="POST" action="/admin/delete_product/${p.id}"><button class="btn btn-danger">Delete</button></form></td>
              </tr>
            `).join('');
        } else {
            // Intelligent DOM patching
            products.forEach(p => {
                let input = document.getElementById('admin-input-' + p.id);
                if (input && document.activeElement !== input) {
                    input.value = p.stock;
                    input.style.color = p.stock < 20 ? 'var(--danger)' : 'var(--text)';
                }
            });
        }
    } catch(e) {}
}
async function updateStock(id, val) {
    try {
        await fetch(`/api/admin/update_stock/${id}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({stock:val})});
        isEditingStock = false;
        loadLiveInventory();
    } catch(e) {}
}
setInterval(loadLiveInventory, 1000);
loadLiveInventory();

async function loadAdminOrders() {
    try {
        let r = await fetch('/api/admin/orders');
        let orders = await r.json();
        document.getElementById('adminOrdersBody').innerHTML = orders.map(o => `
            <tr>
            <td style="font-weight:800; color:var(--text);">#${o.id}</td>
            <td style="font-weight:600;">${o.user}</td>
            <td style="font-weight:800; color:var(--text);">&#8377;${o.total_price}</td>
            <td><span style="background:var(--primary); color:white; padding:4px 8px; border-radius:6px; font-size:12px; font-weight:700; text-transform:uppercase;">${o.status}</span></td>
            <td style="color:var(--subtext); font-size:13px; font-weight:500;">${o.time}</td>
            </tr>
        `).join('');
    } catch(e) {}
}
// Removed unintentional admin polling from customer pages
</script></body></html>'''

# ─── ADMIN PANEL ─────────────────────────────────────────────────────
ADMIN_HTML = '''<!DOCTYPE html><html><head><title>Admin Panel - QuickBasket</title>''' + COMMON_HEAD + '''
<style>
.admin-page{min-height:100vh;background:var(--bg);display:flex;flex-direction:column}
.admin-header{padding:20px 32px;background:var(--surface);border-bottom:1px solid var(--border);display:flex;justify-content:space-between;align-items:center}
.admin-header h1{font-size:1.6rem;font-weight:800;color:var(--text)}
.admin-body{flex:1;padding:32px;display:grid;grid-template-columns:1fr 1fr;gap:32px;max-width:1400px;margin:0 auto;width:100%}
.admin-card{background:var(--surface);border:1px solid var(--border);border-radius:24px;padding:32px;box-shadow:0 10px 40px rgba(0,0,0,0.05)}
.admin-card h2{margin-bottom:20px;color:var(--text);font-size:1.4rem;font-weight:800;display:flex;align-items:center;gap:10px}
.form-group{margin-bottom:16px}
.form-group label{display:block;margin-bottom:8px;color:var(--subtext);font-size:13px;font-weight:600}
td,th{padding:14px;border-bottom:1px solid var(--border);text-align:left;font-size:14px;color:var(--text)}
th{background:var(--bg);font-weight:700;color:var(--subtext);text-transform:uppercase;font-size:12px;letter-spacing:1px}
table { width:100%; border-collapse:collapse; }
.traffic-toggle{display:flex;align-items:center;justify-content:space-between;background:var(--bg);padding:24px;border-radius:16px;border:1px solid var(--border);margin-top:20px}
.switch{position:relative;display:inline-block;width:56px;height:30px}
.switch input{opacity:0;width:0;height:0}
.slider{position:absolute;cursor:pointer;top:0;left:0;right:0;bottom:0;background-color:var(--border);transition:.4s;border-radius:34px}
.slider:before{position:absolute;content:"";height:22px;width:22px;left:4px;bottom:4px;background-color:#fff;transition:.4s;border-radius:50%}
input:checked+.slider{background-color:var(--warn)}
input:checked+.slider:before{transform:translateX(26px)}
.btn-primary { width:auto; border-radius:10px; }
.btn-danger { width:auto; border-radius:10px; padding:6px 12px; font-size:12px; }
@media(max-width:1000px){.admin-body{grid-template-columns:1fr}}
</style></head><body>
<div class="admin-page">
  <div class="admin-header">
    <h1>🛡️ Admin Dashboard</h1>
    <a href="/logout" class="btn" style="background:var(--bg);border:1px solid var(--border);color:var(--text);text-decoration:none">Logout</a>
  </div>
  <div class="admin-body">
    <div class="admin-card">
      <h2>📦 Add Product</h2>
      <form method="POST" action="/admin/add_product">
        <div class="form-group"><label>Name</label><input name="name" required></div>
        <div class="form-group"><label>Category</label><select name="category"><option>Fruits</option><option>Vegetables</option><option>Dairy</option><option>Snacks</option><option>Beverages</option></select></div>
        <div class="form-group"><label>Price (&#8377;)</label><input type="number" name="price" step="0.01" required></div>
        <div class="form-group"><label>Stock</label><input type="number" name="stock" required></div>
        <div class="form-group"><label>Image URL</label><input name="image_url" placeholder="https://..."></div>
        <div class="form-group"><label>Description</label><input name="description"></div>
        <button class="btn btn-primary" style="width:100%;padding:14px;margin-top:10px">Add Product to Store</button>
      </form>
    </div>
    <div>
      
      <div class="admin-card" style="margin-bottom:32px">
        <h2>🌐 Public Hosting</h2>
        <div class="traffic-toggle">
          <div>
            <div style="font-weight:700;font-size:16px;color:var(--text)">Ngrok Tunnel</div>
            <div style="font-size:13px;color:var(--subtext);margin-top:4px">Expose your local app to the public internet securely</div>
          </div>
          <button class="btn btn-primary" style="padding:10px 20px; border-radius:12px; font-weight:700;" onclick="window.location.href='/admin/host'">Launch Web Host</button>
        </div>
      </div>

      <div class="admin-card" style="margin-bottom:32px">
        <h2>🚦 Active Control Center</h2>
        <div class="traffic-toggle">
          <div>
            <div style="font-weight:700;font-size:16px;color:var(--text)">Simulate Traffic Jam</div>
            <div style="font-size:13px;color:var(--subtext);margin-top:4px">Force real-time recalculation of delivery routes</div>
          </div>
          <label class="switch"><input type="checkbox" id="trafficSwitch" onchange="toggleTraffic()"><span class="slider"></span></label>
        </div>
      </div>
      
    </div>
    
    <div class="admin-card" style="margin-bottom:32px">
        <h2>⚡ Kafka Concurrency Simulation</h2>
        <div class="traffic-toggle">
          <div>
            <div style="font-weight:700;font-size:16px;color:var(--text)">Real-Time Locking (Kafka Engine)</div>
            <div style="font-size:13px;color:var(--subtext);margin-top:4px">When ON: lock items at Add To Cart. When OFF: standard checkout failures (traditional locking).</div>
          </div>
          <label class="switch"><input type="checkbox" id="kafkaSwitch" onchange="toggleKafka()"><span class="slider" style="background-color: var(--primary);"></span></label>
        </div>
        
        <div style="margin-top:24px;">
            <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:12px;">
                <div style="font-weight:700;font-size:14px;color:var(--subtext);text-transform:uppercase;">Live Event Log Stream</div>
                <button class="btn btn-danger" onclick="clearKafkaLogs()" style="padding:6px 12px; font-size:12px;">Clear All</button>
            </div>
            <div id="kafkaLog" style="background:#1E293B;color:#10B981;font-family:monospace;font-size:13px;padding:16px;border-radius:12px;height:250px;overflow-y:auto;border:1px solid var(--border);box-shadow:inset 0 4px 20px rgba(0,0,0,0.5);">
            Waiting for events...
            </div>
        </div>
    </div>

      <div class="admin-card" style="margin-bottom:32px; overflow-x:auto;">
        <h2>🧾 Live Order History</h2>
        <table>
          <thead><tr><th>Order ID</th><th>Customer</th><th>Total</th><th>Status</th><th>Time</th></tr></thead>
          <tbody id="adminOrdersBody">
            <tr><td colspan="5" style="text-align:center;padding:24px;color:var(--subtext);">Loading orders...</td></tr>
          </tbody>
        </table>
      </div>
      
      <div class="admin-card" style="overflow-x:auto">
        <h2>📊 Inventory Management</h2>
        <table>
          <thead><tr><th>Name</th><th>Category</th><th>Stock</th><th>Action</th></tr></thead>
          <tbody id="inventoryTableBody">
            <tr><td colspan="4" style="text-align:center;padding:24px;color:var(--subtext);">Loading live inventory...</td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</div>
<script>
async function toggleTraffic(){
  let s=document.getElementById('trafficSwitch').checked?1:0;
  await fetch('/api/traffic/toggle',{method:'POST'});
}
async function checkStatus(){
  let d=await(await fetch('/api/traffic/status')).json();
  document.getElementById('trafficSwitch').checked=d.traffic_level>0;
}
checkStatus();

async function toggleKafka(){
  await fetch('/api/kafka/toggle',{method:'POST'});
}
async function checkKafkaStatus(){
  let d=await(await fetch('/api/kafka/status')).json();
  document.getElementById('kafkaSwitch').checked=d.kafka_on;
}
checkKafkaStatus();

async function clearKafkaLogs() {
    if(!confirm("Are you sure you want to clear all logs?")) return;
    try {
        await fetch('/api/kafka/clear', {method: 'POST'});
        document.getElementById('kafkaLog').innerHTML = "Waiting for events...";
    } catch(e) {}
}
setInterval(async () => {
  try {
      let r = await fetch('/api/kafka/events');
      let events = await r.json();
      let logdiv = document.getElementById('kafkaLog');
      if (events.length === 0) return;
      logdiv.innerHTML = events.map(e => `<div style="margin-bottom:6px"><span style="color:#64748B">[${e.time}]</span> ${e.message}</div>`).join('');
  } catch(e) {}
}, 1000);


let isEditingStock = false;
async function loadLiveInventory() {
    try {
        let r = await fetch('/api/products');
        let products = await r.json();
        let tbody = document.getElementById('inventoryTableBody');
        
        if (tbody.children.length === 0 || tbody.children[0].innerText.includes("Loading")) {
            tbody.innerHTML = products.map(p => `
              <tr id="admin-row-${p.id}">
              <td style="font-weight:600">${p.name}</td><td>${p.category}</td>
              <td>
                <input type="number" id="admin-input-${p.id}" onfocus="isEditingStock=true" onblur="updateStock(${p.id}, this.value)" value="${p.stock}" style="width:70px; padding:6px; border-radius:8px; border:1px solid var(--border); background:var(--bg); color:${p.stock < 20 ? 'var(--danger)' : 'var(--text)'}; font-weight:800; text-align:center; transition:all 0.2s;">
              </td>
              <td><form method="POST" action="/admin/delete_product/${p.id}"><button class="btn btn-danger">Delete</button></form></td>
              </tr>
            `).join('');
        } else {
            // Intelligent DOM patching
            products.forEach(p => {
                let input = document.getElementById('admin-input-' + p.id);
                if (input && document.activeElement !== input) {
                    input.value = p.stock;
                    input.style.color = p.stock < 20 ? 'var(--danger)' : 'var(--text)';
                }
            });
        }
    } catch(e) {}
}
async function updateStock(id, val) {
    try {
        await fetch(`/api/admin/update_stock/${id}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({stock:val})});
        isEditingStock = false;
        loadLiveInventory();
    } catch(e) {}
}
setInterval(loadLiveInventory, 1000);
loadLiveInventory();

async function loadAdminOrders() {
    try {
        let r = await fetch('/api/admin/orders');
        let orders = await r.json();
        document.getElementById('adminOrdersBody').innerHTML = orders.map(o => `
            <tr>
            <td style="font-weight:800; color:var(--text);">#${o.id}</td>
            <td style="font-weight:600;">${o.user}</td>
            <td style="font-weight:800; color:var(--text);">&#8377;${o.total_price}</td>
            <td><span style="background:var(--primary); color:white; padding:4px 8px; border-radius:6px; font-size:12px; font-weight:700; text-transform:uppercase;">${o.status}</span></td>
            <td style="color:var(--subtext); font-size:13px; font-weight:500;">${o.time}</td>
            </tr>
        `).join('');
    } catch(e) {}
}
setInterval(loadAdminOrders, 3000);
loadAdminOrders();
</script></body></html>'''

# ═══════════════════════════════════════════════════════════════════════
if __name__ == '__main__':
    init_db()
    
    # Start background workers
    import threading
    t = threading.Thread(target=analytics_worker, daemon=True)
    t.start()
    
    app.run(debug=True, port=5000)