# 🎯 ENV Trigger для Retry без перезапуска

## Самый простой способ trigger'ить retry в production

### ✅ Как это работает

1. **Consumer мониторит** ENV переменную `KAFKA_FORCE_RETRY` каждую минуту
2. **При изменении значения** автоматически вызывается rebalance
3. **Все непрочитанные сообщения** обрабатываются повторно

### 🚀 Использование

#### В любой момент времени выполните:
```bash
export KAFKA_FORCE_RETRY=retry-$(date +%s)
```

#### Или с произвольным значением:
```bash
export KAFKA_FORCE_RETRY=manual-retry-001
export KAFKA_FORCE_RETRY=fix-api-errors
export KAFKA_FORCE_RETRY=retry-after-maintenance
```

### 📝 Логи

Consumer выведет в логи:
```
INFO | ENV trigger detected - forcing rebalance  old_value= new_value=retry-1694789123
INFO | Rebalance triggered manually - will retry unprocessed messages
INFO | Force rebalance triggered, stopping current claim  partition=0
INFO | Starting to consume messages from partition 0
```

### 🔧 Как это реализовано

```go
// Consumer проверяет ENV переменную каждую минуту
func (c *Consumer) checkEnvTrigger() {
    currentValue := os.Getenv("KAFKA_FORCE_RETRY")
    
    // Если значение изменилось и не пустое
    if currentValue != c.lastEnvValue && currentValue != "" {
        c.logger.Info().
            Str("old_value", c.lastEnvValue).
            Str("new_value", currentValue).
            Msg("ENV trigger detected - forcing rebalance")
        
        c.lastEnvValue = currentValue
        c.TriggerRebalance()
    }
}
```

### 💡 Практические сценарии

#### Сценарий 1: API был недоступен
```bash
# API восстановился, нужно обработать накопленные сообщения
export KAFKA_FORCE_RETRY=api-restored-$(date +%s)
```

#### Сценарий 2: Исправили баг в API
```bash
# Баг исправлен, повторно обрабатываем failed сообщения  
export KAFKA_FORCE_RETRY=bug-fixed-v2.1.3
```

#### Сценарий 3: Плановое обслуживание завершено
```bash
# После maintenance window
export KAFKA_FORCE_RETRY=maintenance-completed
```

### ⚡ Преимущества ENV подхода

- ✅ **Простота** - одна команда
- ✅ **Безопасность** - не требует HTTP доступа к сервису
- ✅ **Логирование** - все изменения видны в логах
- ✅ **Идемпотентность** - повторная установка того же значения ничего не делает
- ✅ **Automation-friendly** - легко интегрировать в скрипты

### 🔄 Сравнение способов

| Способ | Скорость | Простота | Automation |
|--------|----------|----------|------------|
| **ENV** | ~1 мин | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐⭐ |
| **HTTP API** | Мгновенно | ⭐⭐⭐⭐ | ⭐⭐⭐⭐ |
| **Auto rebalance** | ~30 сек | ⭐⭐⭐ | ⭐⭐ |

### 📋 Для DevOps/SRE

Можно создать простой мониторинг скрипт:
```bash
#!/bin/bash
# check_kafka_consumer.sh

# Проверяем количество ошибок
ERRORS=$(curl -s http://localhost:8081/api/consumer/stats | jq '.error_count')

if [ "$ERRORS" -gt 10 ]; then
  echo "Too many errors ($ERRORS), triggering retry..."
  export KAFKA_FORCE_RETRY=auto-retry-$(date +%s)
fi
```

### 🎯 Заключение

**ENV триггер - самый простой и надежный способ** для production окружений:
- Не требует HTTP доступа
- Работает через стандартные механизмы ОС
- Легко автоматизируется
- Полностью логируется

**Рекомендация**: Используйте ENV триггер для routine операций, HTTP API для срочных случаев.
