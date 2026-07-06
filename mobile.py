"""
mobile.py — Mobile API handlers for the NSE Stock Recommendations service.

Since GCP Cloud Functions Framework routes ALL requests to hello_http (bypassing
Flask routing), these are plain functions called directly from hello_http based on
request.path. Each function takes (request, db, IST) and returns a Flask Response.
"""

from flask import jsonify
from datetime import datetime, timedelta
from google.cloud import firestore
import traceback


def _handle_picks(request, db, IST):
    """Return top picks for a specific date (defaults to the latest available record in DB)."""
    try:
        date_str = request.args.get('date')
        now = datetime.now(IST)
        today_str = now.strftime('%Y-%m-%d')

        # If a specific date is requested, query it directly
        if date_str:
            doc = db.collection('daily_picks').document(date_str).get()
            if doc.exists:
                data = doc.to_dict()
                return jsonify({
                    "date": data.get("date"),
                    "picks": data.get("picks", []),
                    "regime": data.get("regime", {}),
                    "funnel": data.get("funnel", {}),
                    "candidates_total": data.get("candidates_total", 0),
                    "market_status": {
                        "is_open": True,
                        "status_code": "OPEN",
                        "message": f"Market data loaded for {date_str}"
                    }
                }), 200
            else:
                return jsonify({
                    "date": date_str,
                    "picks": [],
                    "regime": {},
                    "funnel": {},
                    "candidates_total": 0,
                    "market_status": {
                        "is_open": False,
                        "status_code": "NOT_FOUND",
                        "message": f"No recommendations found for date: {date_str}"
                    }
                }), 200

        # If no date requested (default landing page), try today first
        doc = db.collection('daily_picks').document(today_str).get()
        if doc.exists:
            data = doc.to_dict()
            return jsonify({
                "date": data.get("date"),
                "picks": data.get("picks", []),
                "regime": data.get("regime", {}),
                "funnel": data.get("funnel", {}),
                "candidates_total": data.get("candidates_total", 0),
                "market_status": {
                    "is_open": True,
                    "status_code": "OPEN",
                    "message": "Market data loaded successfully"
                }
            }), 200

        # Today's scan isn't published yet (weekend, holiday, or before 5:30 PM).
        # Fallback to the latest record in the DB so the user doesn't see an empty page.
        docs = (
            db.collection('daily_picks')
            .order_by('date', direction=firestore.Query.DESCENDING)
            .limit(1)
            .get()
        )
        
        is_weekend = now.weekday() >= 5
        if is_weekend:
            status_code, message = "WEEKEND", "Market is closed today (Weekend)."
        elif now.hour < 17:
            status_code, message = (
                "AWAITING_SCAN",
                "Today's picks will be published after market close (around 5:30 PM IST)."
            )
        else:
            status_code, message = "HOLIDAY", "Today market is not available due to a market holiday."

        if docs:
            data = docs[0].to_dict()
            return jsonify({
                "date": data.get("date"), # Return the actual date of the report!
                "picks": data.get("picks", []),
                "regime": data.get("regime", {}),
                "funnel": data.get("funnel", {}),
                "candidates_total": data.get("candidates_total", 0),
                "market_status": {
                    "is_open": not is_weekend and now.hour < 17,
                    "status_code": status_code,
                    "message": f"{message} Showing latest report from {data.get('date')}."
                }
            }), 200
        else:
            # Fallback if DB is completely empty
            return jsonify({
                "date": today_str,
                "picks": [],
                "regime": {},
                "funnel": {},
                "candidates_total": 0,
                "market_status": {
                    "is_open": False,
                    "status_code": status_code,
                    "message": message
                }
            }), 200

    except Exception as e:
        return jsonify({"error": str(e), "trace": traceback.format_exc()}), 500


def _handle_strategies(request, db, IST):
    """Return rolling historical picks with exit status (last N days)."""
    try:
        days = request.args.get('days', default=30, type=int)
        latest_bhav_docs = (
            db.collection('bhavcopy')
            .order_by('date', direction=firestore.Query.DESCENDING)
            .limit(1)
            .get()
        )
        latest_prices = {}
        if latest_bhav_docs:
            bhav_data = latest_bhav_docs[0].to_dict()
            latest_prices = {
                sym: info.get('c')
                for sym, info in bhav_data.get('stocks', {}).items()
            }

        cutoff_date = (datetime.now(IST) - timedelta(days=days)).strftime('%Y-%m-%d')
        picks_docs = (
            db.collection('daily_picks')
            .where('date', '>=', cutoff_date)
            .order_by('date', direction=firestore.Query.DESCENDING)
            .get()
        )

        historical_picks = []
        today_date = datetime.now(IST).date()
        for doc in picks_docs:
            doc_data = doc.to_dict()
            pick_date_str = doc_data.get('date', doc.id)
            pick_date = datetime.strptime(pick_date_str, '%Y-%m-%d').date()
            days_held = (today_date - pick_date).days
            for p in doc_data.get('picks', []):
                sym = p.get('symbol')
                entry = p.get('entry') or p.get('entry_close', 0.0)
                sl = p.get('stop_loss')
                tw = p.get('target_week')
                tm = p.get('target_month')
                current_price = latest_prices.get(sym, entry)
                status = 'OPEN'
                if sl and current_price <= sl:
                    status = 'SL HIT'
                elif tm and current_price >= tm:
                    status = '1M TGT ✓'
                elif tw and current_price >= tw:
                    status = '1W TGT ✓'
                elif days_held > 21:
                    status = 'EXPIRED'
                historical_picks.append({
                    "symbol": sym,
                    "setup": p.get('setup', ''),
                    "entry": entry,
                    "stop_loss": sl,
                    "sl_pct": p.get('sl_pct', round((sl / entry - 1) * 100, 1) if sl and entry else -3.6),
                    "target_week": tw,
                    "target_week_pct": p.get('target_week_pct', round((tw / entry - 1) * 100, 1) if tw and entry else 3.0),
                    "target_month": tm,
                    "target_month_pct": p.get('target_month_pct', round((tm / entry - 1) * 100, 1) if tm and entry else 7.0),
                    "rr_month": p.get('rr_month', 2.0),
                    "dod_pct": p.get('dod_pct', 0.0),
                    "ret_21d_pct": p.get('ret_21d_pct', 0.0),
                    "atr_pct": p.get('atr_pct', 2.0),
                    "turnover_cr": p.get('turnover_cr', 0.0),
                    "primary_sector": p.get('primary_sector', 'Equity'),
                    "news_sentiment_avg": p.get('news_sentiment_avg', 0.0),
                    "pick_date": pick_date_str,
                    "current_price": current_price,
                    "status": status,
                    "days_held": days_held
                })
        return jsonify(historical_picks), 200
    except Exception as e:
        return jsonify({"error": str(e), "trace": traceback.format_exc()}), 500


def _handle_news(request, db, IST):
    """Extract and aggregate latest news sentiment items from recent scans."""
    try:
        days = request.args.get('days', default=7, type=int)
        cutoff_date = (datetime.now(IST) - timedelta(days=days)).strftime('%Y-%m-%d')
        picks_docs = (
            db.collection('daily_picks')
            .where('date', '>=', cutoff_date)
            .order_by('date', direction=firestore.Query.DESCENDING)
            .get()
        )
        news_feed, seen_headlines = [], set()
        for doc in picks_docs:
            doc_data = doc.to_dict()
            date_str = doc_data.get('date', doc.id)
            dt = datetime.strptime(date_str, '%Y-%m-%d')
            today_str = datetime.now(IST).strftime('%Y-%m-%d')
            yesterday_str = (datetime.now(IST) - timedelta(days=1)).strftime('%Y-%m-%d')
            if date_str == today_str:
                display_time = 'Today'
            elif date_str == yesterday_str:
                display_time = 'Yesterday'
            else:
                display_time = dt.strftime('%d %B')
            for p in doc_data.get('picks', []):
                news = p.get('news')
                if news and isinstance(news, dict):
                    headline = news.get('headline', '').strip()
                    if headline and headline not in seen_headlines:
                        seen_headlines.add(headline)
                        news_feed.append({
                            "symbol": p.get('symbol'),
                            "headline": headline,
                            "url": news.get('url', 'https://www.nseindia.com'),
                            "source": news.get('source') or 'Market News',
                            "sentiment": news.get('sentiment', p.get('news_sentiment_avg', 0.0)),
                            "provider": news.get('provider') or 'marketaux',
                            "timestamp": display_time
                        })
        return jsonify(news_feed), 200
    except Exception as e:
        return jsonify({"error": str(e), "trace": traceback.format_exc()}), 500


def _handle_login(request, db):
    """Authenticate user credentials using firestore users collection.
    
    If the users collection is empty, auto-seeds a default admin/admin123 user.
    """
    try:
        if request.method == 'OPTIONS':
            return '', 200

        data = request.get_json(silent=True) or {}
        username = data.get('username', '').strip().lower()
        password = data.get('password', '')

        if not username or not password:
            return jsonify({"success": False, "message": "Username and password are required"}), 400

        # Reference to users collection
        users_ref = db.collection('users')

        # Auto-seed check: if users collection has no docs, create a default user
        user_docs = list(users_ref.limit(1).stream())
        if not user_docs:
            users_ref.document('admin').set({
                'username': 'admin',
                'password': 'admin123',
                'created_at': datetime.now()
            })
            # Re-read
            user_docs = list(users_ref.limit(1).stream())

        # Check credentials
        user_doc_ref = users_ref.document(username).get()
        if not user_doc_ref.exists:
            return jsonify({"success": False, "message": "Wrong username or password"}), 401

        user_data = user_doc_ref.to_dict()
        if user_data.get('password') == password:
            return jsonify({
                "success": True, 
                "message": "Login successful",
                "user": {
                    "username": username
                }
            }), 200
        else:
            return jsonify({"success": False, "message": "Wrong username or password"}), 401

    except Exception as e:
        return jsonify({"error": str(e), "trace": traceback.format_exc()}), 500


# Keep register_routes for local Flask development (no-op on GCP Cloud Functions)
def register_routes(app, db, IST):
    """Register routes for local Gunicorn/Flask dev. On GCP, hello_http dispatches directly."""
    @app.route("/api/picks", methods=["GET", "OPTIONS"])
    def api_get_picks():
        return _handle_picks(flask_request, db, IST)

    @app.route("/api/strategies", methods=["GET", "OPTIONS"])
    def api_get_strategies():
        return _handle_strategies(flask_request, db, IST)

    @app.route("/api/news", methods=["GET", "OPTIONS"])
    def api_get_news():
        return _handle_news(flask_request, db, IST)

    @app.route("/api/login", methods=["POST", "OPTIONS"])
    def api_login():
        return _handle_login(flask_request, db)

    # local import only needed for register_routes
    from flask import request as flask_request  # noqa: F811
