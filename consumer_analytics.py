import json
from kafka import KafkaConsumer
from collections import defaultdict, Counter
import pandas as pd
import matplotlib.pyplot as plt
from datetime import datetime
import numpy as np

# Require Data Structure
user_behavior = defaultdict(list)           # history of actions per user
session_data = defaultdict(dict)             # session data
hourly_activity = defaultdict(int)           # activity per hour
conversion_funnel = Counter()                # conversion funnel (view -> cart -> purchase)
revenue_data = []                            # revenue data
product_performance = defaultdict(lambda: {
    'views': 0,
    'cart_adds': 0,
    'purchases': 0,
    'revenue': 0
})

# adds for analytics
user_action_count = Counter()                # actions count per user
user_revenue = defaultdict(float)            # revenue per user
session_actions = defaultdict(list)          # actions per session
session_revenue = defaultdict(float)         # revenue per session

#  Functions for calculatar besenese Matrix
def calculate_conversion_rates():
    """
    Calculate view - cart - purchase conversion rates
    Рассчитать конверсии view - cart - purchase
    """
    views = conversion_funnel['view']
    carts = conversion_funnel['cart']
    purchases = conversion_funnel['purchase']
    
    view_to_cart = (carts / views * 100) if views > 0 else 0
    cart_to_purchase = (purchases / carts * 100) if carts > 0 else 0
    view_to_purchase = (purchases / views * 100) if views > 0 else 0
    
    return {
        'view_to_cart': round(view_to_cart, 2),
        'cart_to_purchase': round(cart_to_purchase, 2),
        'view_to_purchase': round(view_to_purchase, 2)
    }

def calculate_average_session_value():
    """ 
    Средний чек сессии
    Avarage session value (avarage revenue pre session)
    """
    if len(session_revenue) == 0:
        return 0
    total_revenue = sum(session_revenue.values())
    avg_value = total_revenue / len(session_revenue)
    return round(avg_value, 2)

def find_top_customers():
    """
    Топ-5 самых активных пользователей
    Top 5 most active users by action count
    """ 
    top_users = user_action_count.most_common(5)
    return [(user_id, count) for user_id, count in top_users] 

def detect_abandonment_sessions():
    """
    Find sessions with cart but no purchase
    Найти сессии с добавлением в корзину без покупки
    """
    abandoned = []
    for session_id, actions in session_actions.items():
        has_cart = any(a.get('action') in ['add_to_cart', 'cart'] for a in actions)
        has_purchase = any(a.get('action') == 'purchase' for a in actions)
        if has_cart and not has_purchase:
            abandoned.append(session_id)
    return abandoned

def calculate_product_performance_summary():
    """Get top products by revenue"""
    products = []
    for product, stats in product_performance.items():
        if stats['revenue'] > 0:
            products.append((product, stats['revenue'], stats['purchases']))
    products.sort(key=lambda x: x[1], reverse=True)
    return products[:5]  # top 5


# Создайте систему алертов
def check_for_alerts(recent_events, total_events, last_50_events):
    """
    check for suspicious activity and business problems
    Проверить на подозрительную активность и бизнес-проблемы 
    """
    alerts = []
    
    # Alert 1: Too many logout actions (>50% of all actions)
    if total_events > 0:
        logout_count = conversion_funnel.get('logout', 0)
        logout_percentage = (logout_count / total_events) * 100
        if logout_percentage > 50:
            alerts.append(f"High logout rate: {logout_percentage:.1f}% of all actions")
    
    # Alert 2: High cart abandonment (cart without purchase)
    abandoned_sessions = detect_abandonment_sessions()
    if len(abandoned_sessions) > 3:
        alerts.append(f"High cart abandonment: {len(abandoned_sessions)} sessions with cart but no purchase")
    
    # Alert 3 One user does >10 actions per minute
    # Simplified: check if any user has more than 10 actions in recent events
    recent_user_counts = Counter()
    for event in recent_events:
        recent_user_counts[event.get('user_id')] += 1
    for user_id, count in recent_user_counts.items():
        if count > 10:
            alerts.append(f"Suspicious activity: User {user_id} performed {count} actions recently")
    
    # Alert 4 No purchases in last 50 events
    purchases_in_last_50 = sum(1 for e in last_50_events if e.get('action') == 'purchase')
    if purchases_in_last_50 == 0 and len(last_50_events) >= 50:
        alerts.append("No purchases detected in last 50 events!")
    
    return alerts

# Добавьте экспорт данных
def export_session_data_to_csv():
    """
    Save session data to CSV file
    Сохранить данные о сессиях в CSV для дальнейшего анализа
    """
    session_list = []
    for session_id, actions in session_actions.items():
        session_list.append({
            'session_id': session_id,
            'user_id': actions[0].get('user_id') if actions else None,
            'action_count': len(actions),
            'has_purchase': any(a.get('action') == 'purchase' for a in actions),
            'has_cart': any(a.get('action') in ['add_to_cart', 'cart'] for a in actions),
            'revenue': session_revenue.get(session_id, 0),
            'start_time': actions[0].get('timestamp') if actions else None,
            'end_time': actions[-1].get('timestamp') if actions else None
        })

    # Создайте DataFrame с данными сессий и сохраните в user_sessions.csv
    df = pd.DataFrame(session_list)
    df.to_csv('user_sessions.csv', index=False)
    print(f" Session data exported to user_sessions.csv ({len(df)} sessions)")

def save_real_time_metrics():
    """
    Save current metrics to JSON file
    Сохранить текущие метрики в JSON файл
    """
    conversion_rates = calculate_conversion_rates()
    top_customers = find_top_customers()
    top_products = calculate_product_performance_summary()
    
    metrics = {
        'timestamp': datetime.now().isoformat(),
        'total_events': sum(conversion_funnel.values()),
        'total_revenue': sum(revenue_data),
        'unique_users': len(user_behavior),
        'unique_sessions': len(session_data),
        'conversion_rates': conversion_rates,
        'average_session_value': calculate_average_session_value(),
        'top_customers': [{'user_id': uid, 'actions': count} for uid, count in top_customers],
        'top_products': [{'product': p, 'revenue': r, 'purchases': pur} for p, r, pur in top_products],
        'abandoned_sessions': len(detect_abandonment_sessions()),
        'action_distribution': dict(conversion_funnel)
    }
    
    with open('metrics_snapshot.json', 'w') as f:
        json.dump(metrics, f, indent=2)
    print("Metrics saved to metrics_snapshot.json")


# Consumer 
consumer = KafkaConsumer(
    'user-actions',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='analytics-group'
)

message_count = 0
recent_events = []          # store recent events for alerts
last_50_events = []         # store last 50 events for purchase detection

try:
    for message in consumer:
        event = message.value
        message_count += 1
        
        # Extract hour from timestamp
        try:
            dt = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00'))
            hour = dt.hour
            hourly_activity[hour] += 1
        except:
            hourly_activity[datetime.now().hour] += 1
        
        # Update user behavior
        user_id = event['user_id']
        action = event['action']
        user_behavior[user_id].append(action)
        user_action_count[user_id] += 1

        # Update session data
        session_id = event.get('session_id', f"session_{user_id}_{message_count}")
        session_data[session_id] = {'user_id': user_id, 'last_action': action}
        session_actions[session_id].append(event)
        
        # Update conversion funnel
        if action in ['view_product', 'view']:
            conversion_funnel['view'] += 1
        elif action in ['add_to_cart', 'cart']:
            conversion_funnel['cart'] += 1
        elif action == 'purchase':
            conversion_funnel['purchase'] += 1
        elif action == 'logout':
            conversion_funnel['logout'] += 1

        # update product performance
        product = event.get('product')
        if product:
            if action in ['view_product', 'view']:
                product_performance[product]['views'] += 1
            elif action in ['add_to_cart', 'cart']:
                product_performance[product]['cart_adds'] += 1
            elif action == 'purchase':
                product_performance[product]['purchases'] += 1
                price = event.get('price', 0)
                if price:
                    product_performance[product]['revenue'] += price
            
        # Update revenue data
        price = event.get('price')
        if price and action == 'purchase':
            revenue_data.append(price)
            user_revenue[user_id] += price
            session_revenue[session_id] += price

        # Store events for alerts 
        recent_events.append(event)
        if len(recent_events) > 100:
            recent_events.pop(0)
        
        last_50_events.append(event)
        if len(last_50_events) > 50:
            last_50_events.pop(0)

        print(f"Message {message_count}: {action} - {event.get('product', 'N/A')} - User {user_id}")
            
        # View data every 20 messages
        if message_count % 20 == 0:
            print("\n" + "=" * 60)
            print(f"STATISTICS after {message_count} messages")

            # Conversion rates 
            conv = calculate_conversion_rates()
            print(f"\n Conversion Rates:")
            print(f"   View  Cart: {conv['view_to_cart']}%")
            print(f"   Cart  Purchase: {conv['cart_to_purchase']}%")
            print(f"   View  Purchase: {conv['view_to_purchase']}%")

            # Average session value 
            print(f"\n Average Session Value: ${calculate_average_session_value()}")

            # Top Customers
            top = find_top_customers()
            print(f"\n Top 5 Customers:")
            for user, count in top:
                print(f"   User {user}: {count} actions")

            # Abandonment sessions
            abandoned = detect_abandonment_sessions()
            print(f"\n Abandoned Sessions (cart no purchase): {len(abandoned)}")

            # Check for alerts 
            alerts = check_for_alerts(recent_events, message_count, last_50_events)
            if alerts:
                print(f"\n ALERTS:")
                for alert in alerts:
                    print(f"   {alert}")
            
            # Export data every 20 messages
            export_session_data_to_csv()
            save_real_time_metrics()

except KeyboardInterrupt:
    print("\n" + "=" * 60)
    print(f"\n\n Consumer stopped after {message_count} messages")
    print("\n Final Statistics:")
    print(f"   Total events: {message_count}")
    print(f"   Unique users: {len(user_behavior)}")
    print(f"   Total revenue: ${sum(revenue_data):.2f}")
    print(f"   Unique sessions: {len(session_data)}")
    
    # Final export
    export_session_data_to_csv()
    save_real_time_metrics()
    print("\n Final data exported successfully!")

# Часть 3: Создание визуализаций
# Dashboard из 6 графиков
def create_dashboard():
    """
    Create 6 subplots dashboard and save as kafka_analytics_dashboard.png
    """
    plt.figure(figsize=(16, 12))

    # График 1: Воронка конверсии (bar plot)
    # Покажите: просмотры - корзина - покупки
    plt.subplot(2, 3, 1)
    funnel_data = []
    funnel_labels = []
    if conversion_funnel.get('view', 0) > 0:
        funnel_data.append(conversion_funnel['view'])
        funnel_labels.append('Views')
    if conversion_funnel.get('cart', 0) > 0:
        funnel_data.append(conversion_funnel['cart'])
        funnel_labels.append('Cart')
    if conversion_funnel.get('purchase', 0) > 0:
        funnel_data.append(conversion_funnel['purchase'])
        funnel_labels.append('Purchases')

    color_funnel = ['#3498db', '#f39c12', '#2ecc71']
    bars = plt.bar(funnel_labels, funnel_data, color=color_funnel[:len(funnel_data)])
    plt.title("Воронка конверсии", fontsize=12, fontweight='bold')
    plt.ylabel('Количество событий')
    plt.xlabel('Этап')
    for bar, val in zip(bars, funnel_data):
        plt.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.5,
                 str(val), ha='center', va='bottom', fontsize=9)
    plt.grid(axis='y', alpha=0.3)

    # График 2: Топ продуктов по выручке (horizontal bar)
    # Покажите выручку по каждому продукту
    plt.subplot(2, 3, 2)
    product_revenue = []
    product_names = []
    for product, stats in product_performance.items():
        if stats['revenue'] > 0:
            product_revenue.append(stats['revenue'])
            product_names.append(product)
    
    if product_revenue:
        # Sort by revenue descending 
        sorted_pairs = sorted(zip(product_revenue, product_names), reverse=True)
        product_revenue_sorted = [p[0] for p in sorted_pairs[:8]]  # top 8
        product_names_sorted = [p[1] for p in sorted_pairs[:8]]

        plt.barh(product_names_sorted, product_revenue_sorted, color='#e74c3c')
        plt.title('Топ продуктов по выручке', fontsize=12, fontweight='bold')
        plt.xlabel('Выручка ($)')
        plt.ylabel('Продукт')
        plt.grid(axis='x', alpha=0.3)
    else:
        plt.text(0.5, 0.5, 'No revenue data yet', ha='center', va='center', transform=plt.gca().transAxes)
        plt.title('Top Products by Revenue', fontsize=12, fontweight='bold')
    
    # График 3: Активность пользователей (scatter plot)
    # X user_id, Y = количество действий, размер точки = выручка
    plt.subplot(2, 3, 3)
    user_ids = []
    action_counts = []
    user_revenue_list = []

    for user_id, actions in user_behavior.items():
        user_ids.append(user_id)
        action_counts.append(len(actions))
        user_revenue_list.append(user_revenue.get(user_id, 0) + 10)  # +10 for size visibility
    
    if user_ids:
        scatter = plt.scatter(user_ids, action_counts, s=user_revenue_list, alpha=0.6,
                              c=action_counts, cmap='viridis')
        plt.colorbar(scatter, label='Action Count')
        plt.title('Активность пользователей', fontsize=12, fontweight='bold')
        plt.xlabel('ID пользователя')
        plt.ylabel('Количество действий')
        plt.grid(alpha=0.3)
    else:
        plt.text(0.5, 0.5, 'No user activity data yet', ha='center', va='center', transform=plt.gca().transAxes)
        plt.title('User Activity', fontsize=12, fontweight='bold')

    # График 4: Распределение длины сессий (histogram)
    # Гистограмма количества действий в сессии
    plt.subplot(2, 3, 4) 
    session_lengths = [len(actions) for actions in session_actions.values()]

    if session_lengths:
        plt.hist(session_lengths, bins=range(1, max(session_lengths) + 2),
                 edgecolor='black', color='#3498db', alpha=0.7)
        plt.title('Распределение длины сессий', fontsize=12, fontweight='bold')
        plt.xlabel('Количество действий в сессии')
        plt.ylabel('Количество сессий')
        plt.xticks(range(1, max(session_lengths) + 1))
        plt.grid(axis='y', alpha=0.3)
    else:
        plt.text(0.5, 0.5, 'No session data yet', ha='center', va='center', transform=plt.gca().transAxes)
        plt.title('Session Length Distribution', fontsize=12, fontweight='bold')

    # График 5: Активность по времени (line plot)
    # Эмуляция активности по часам дня 
    plt.subplot(2, 3, 5)
    hours = list(range(24))
    hourly_counts = [hourly_activity.get(h, 0) for h in hours]

    plt.plot(hours, hourly_counts, marker='o', linestyle='-', color='#2ecc71',
             linewidth=2, markersize=4)
    plt.fill_between(hours, hourly_counts, alpha=0.3, color='#2ecc71')
    plt.title('Активность по времени', fontsize=12, fontweight='bold')
    plt.xlabel('Час дня')
    plt.ylabel('Количество событий')
    plt.xticks(range(0, 24, 3))
    plt.grid(alpha=0.3)

    # График 6: Соотношение типов действий (pie chart)
    # Круговая диаграмма распределения действий
    plt.subplot(2, 3, 6)
    action_types = []
    action_counts_pie = []

    # Filter out actions with zero count
    for action, count in conversion_funnel.items():
        if count > 0:
            action_types.append(action.capitalize())
            action_counts_pie.append(count)
    
    if action_counts_pie:
        colors_pie = ['#3498db', '#e74c3c', '#2ecc71', '#f39c12', '#9b59b6']
        plt.pie(action_counts_pie, labels=action_types, autopct='%1.1f%%',
                startangle=90, colors=colors_pie[:len(action_counts_pie)])
        plt.title('Распределение типов действий', fontsize=12, fontweight='bold')
    else:
        plt.text(0.5, 0.5, 'No action data yet', ha='center', va='center', transform=plt.gca().transAxes)
        plt.title('Распределение типов действий', fontsize=12, fontweight='bold')
    
    plt.tight_layout()
    plt.savefig('kafka_analytics_dashboard.png', dpi=150, bbox_inches='tight')
    plt.close()
    print(" Dashboard saved to kafka_analytics_dashboard.png")

# Интерактивный отчет (Executive Summary)
def print_executive_summary():
    """
    Print executive summary for management
    Напечатать executive summary для руководства
    """
    print("\n" + "=" * 60)
    print("REAL-TIME ANALYTICS REPORT")

    # Total events
    total_events = sum(conversion_funnel.values())
    print(f"\n Total events processed: {total_events}")

    # Unique users
    unique_users = len(user_behavior)
    print(f" Unique users: {unique_users}")

    # Conversion rates 
    conv = calculate_conversion_rates()
    print(f"\n Conversion Rates:")
    print(f"   View  Cart: {conv['view_to_cart']}%")
    print(f"   Cart  Purchase: {conv['cart_to_purchase']}%")
    print(f"   View  Purchase: {conv['view_to_purchase']}%")
    
    # Total revenue
    total_revenue = sum(revenue_data)
    print(f"\n Total revenue: ${total_revenue:.2f}")
    
    # Average session value
    avg_session_value = calculate_average_session_value()
    print(f" Average session value: ${avg_session_value}")
    
    # Top product
    top_products = calculate_product_performance_summary()
    if top_products:
        top_product, top_revenue, top_purchases = top_products[0]
        print(f"\n Top product: {top_product} (${top_revenue:.2f}, {top_purchases} purchases)")
    
    # Alerts
    # Get recent events for alerts (use last 100 events)
    recent_for_alerts = []
    for session_acts in session_actions.values():
        recent_for_alerts.extend(session_acts[-10:])  # get some recent events
    
    # session_actions for last_50_events
    all_events_list = []
    for session_acts in session_actions.values():
        all_events_list.extend(session_acts)
    last_50_events_list = all_events_list[-50:] if len(all_events_list) > 50 else all_events_list
    
    alerts = check_for_alerts(recent_for_alerts[-100:], total_events, last_50_events_list)
    
    if alerts:
        print(f"\n ALERTS ({len(alerts)}):")
        for alert in alerts:
            print(f"   {alert}")
    else:
        print(f"\n No active alerts")
    
    # Abandoned sessions
    abandoned = detect_abandonment_sessions()
    print(f"\n Abandoned sessions (cart without purchase): {len(abandoned)}")
    

# Call dashboard and executive summary
create_dashboard()
print_executive_summary()