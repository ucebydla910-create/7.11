using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading;

enum CellStatus
{
    Queued,
    Diagnosing,
    WaitingForCharge,
    Charging,
    WaitingForCalibration,
    Calibration,
    Completed,
    Canceled,
    Faulted
}

class Cell
{
    public int Id { get; }
    public CellStatus Status { get; set; } = CellStatus.Queued;

    public Cell(int id) => Id = id;
}

class Station
{
    public readonly ConcurrentDictionary<int, CellStatus> Results = new();
    public readonly SemaphoreSlim Charger;
    public readonly Mutex CalibrationMutex = new();
    public readonly CountdownEvent Countdown;

    public readonly CancellationTokenSource Cts = new();

    public readonly object LogLock = new();

    public int ChargeSuccess;
    public int CalibrationSuccess;
    public int InterruptedCharge;
    public int InterruptedCalibration;

    public Station(int slots, int count)
    {
        Charger = new SemaphoreSlim(slots, slots);
        Countdown = new CountdownEvent(count);
    }

    public void Log(int id, string message)
    {
        lock (LogLock)
        {
            Console.WriteLine(
                $"[{DateTime.Now:HH:mm:ss.fff}] " +
                $"Поток {Environment.CurrentManagedThreadId} | " +
                $"Ячейка {id} | {message}");
        }
    }

    public void SetStatus(Cell cell, CellStatus status)
    {
        cell.Status = status;
        Results[cell.Id] = status;
        Log(cell.Id, $"Статус: {status}");
    }

    public static void Simulate(int milliseconds, CancellationToken token)
    {
        Stopwatch sw = Stopwatch.StartNew();
        long value = 1;

        while (sw.ElapsedMilliseconds < milliseconds)
        {
            token.ThrowIfCancellationRequested();

            for (int i = 0; i < 10000; i++)
                value = (value * 31 + i) % 1000000007;
        }

        GC.KeepAlive(value);
    }

    public void Process(Cell cell)
    {
        bool chargeAcquired = false;
        bool mutexAcquired = false;

        try
        {
            CancellationToken token = Cts.Token;
            token.ThrowIfCancellationRequested();

            // 1. Диагностика
            SetStatus(cell, CellStatus.Diagnosing);
            Log(cell.Id, "Диагностика начата");

            Simulate(300, token);

            Log(cell.Id, "Диагностика завершена");

            // 2. Зарядка
            SetStatus(cell, CellStatus.WaitingForCharge);
            Log(cell.Id, "Ожидание слота зарядки");

            try
            {
                Charger.Wait(token);
                chargeAcquired = true;
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref InterruptedCharge);
                Log(cell.Id, "Ожидание зарядки прервано");
                throw;
            }

            Log(cell.Id, "Слот зарядки получен");

            try
            {
                token.ThrowIfCancellationRequested();

                SetStatus(cell, CellStatus.Charging);
                Log(cell.Id, "Зарядка начата");

                Simulate(500, token);

                Interlocked.Increment(ref ChargeSuccess);
                Log(cell.Id, "Зарядка завершена");
            }
            finally
            {
                if (chargeAcquired)
                {
                    Charger.Release();
                    chargeAcquired = false;
                    Log(cell.Id, "Слот зарядки освобождён");
                }
            }

            // 3. Калибровка
            SetStatus(cell, CellStatus.WaitingForCalibration);
            Log(cell.Id, "Ожидание калибровочного стенда");

            try
            {
                int result = WaitHandle.WaitAny(
                    new WaitHandle[]
                    {
                        CalibrationMutex,
                        token.WaitHandle
                    });

                if (result == 1)
                {
                    Interlocked.Increment(ref InterruptedCalibration);
                    Log(cell.Id, "Ожидание калибровки прервано");
                    throw new OperationCanceledException(token);
                }

                mutexAcquired = true;
            }
            catch (AbandonedMutexException)
            {
                // Мьютекс получен, несмотря на исключение.
                mutexAcquired = true;
            }

            Log(cell.Id, "Калибровочный стенд получен");

            try
            {
                token.ThrowIfCancellationRequested();

                SetStatus(cell, CellStatus.Calibration);
                Log(cell.Id, "Калибровка начата");

                Simulate(400, token);

                Interlocked.Increment(ref CalibrationSuccess);
                Log(cell.Id, "Калибровка завершена");
            }
            finally
            {
                if (mutexAcquired)
                {
                    CalibrationMutex.ReleaseMutex();
                    mutexAcquired = false;
                    Log(cell.Id, "Калибровочный стенд освобождён");
                }
            }

            SetStatus(cell, CellStatus.Completed);
        }
        catch (OperationCanceledException)
        {
            SetStatus(cell, CellStatus.Canceled);
            Log(cell.Id, "Обработка отменена");
        }
        catch (Exception ex)
        {
            SetStatus(cell, CellStatus.Faulted);
            Log(cell.Id, $"Ошибка: {ex.Message}");
        }
        finally
        {
            if (chargeAcquired)
                Charger.Release();

            if (mutexAcquired)
                CalibrationMutex.ReleaseMutex();

            Countdown.Signal();
        }
    }

    public void Dispose()
    {
        Charger.Dispose();
        CalibrationMutex.Dispose();
        Countdown.Dispose();
        Cts.Dispose();
    }
}

class Program
{
    static void Main()
    {
        const int cellCount = 20;
        const int chargingSlots = 4;
        const int autoCancelMs = 0; // 0 = без автоматической отмены

        var station = new Station(chargingSlots, cellCount);
        var cells = Enumerable.Range(1, cellCount)
            .Select(id => new Cell(id))
            .ToArray();

        int startWorkers;
        int startIo;

        ThreadPool.GetAvailableThreads(
            out startWorkers, out startIo);

        Console.WriteLine("===== ЗАПУСК СТАНЦИИ =====");
        Console.WriteLine($"Количество ячеек: {cellCount}");
        Console.WriteLine($"Слотов зарядки: {chargingSlots}");
        Console.WriteLine($"Свободных рабочих потоков: {startWorkers}");
        Console.WriteLine($"Свободных IO-потоков: {startIo}");

        Stopwatch timer = Stopwatch.StartNew();

        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;

            try
            {
                station.Cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Приложение уже завершает работу.
            }
        };

        if (autoCancelMs > 0)
            station.Cts.CancelAfter(autoCancelMs);

        // Постановка каждой ячейки в пул потоков.
        foreach (Cell cell in cells)
        {
            station.Log(cell.Id, "Ячейка поставлена в очередь");

            bool queued = ThreadPool.QueueUserWorkItem(
                state =>
                {
                    var item = (Cell)state!;
                    station.Process(item);
                },
                cell);

            if (!queued)
            {
                station.SetStatus(cell, CellStatus.Faulted);
                station.Log(cell.Id, "Не удалось поставить задачу в пул");
                station.Countdown.Signal();
            }
        }

        // Ожидание завершения ВСЕХ рабочих элементов.
        station.Countdown.Wait();

        timer.Stop();

        ThreadPool.GetAvailableThreads(
            out int endWorkers, out int endIo);

        // Итоговая статистика.
        int completed = station.Results.Values.Count(
            x => x == CellStatus.Completed);

        int canceled = station.Results.Values.Count(
            x => x == CellStatus.Canceled);

        int faulted = station.Results.Values.Count(
            x => x == CellStatus.Faulted);

        Console.WriteLine("\n===== ИТОГИ РАБОТЫ =====");

        Console.WriteLine($"Всего ячеек: {cellCount}");
        Console.WriteLine($"Completed: {completed}");
        Console.WriteLine($"Canceled: {canceled}");
        Console.WriteLine($"Faulted: {faulted}");

        Console.WriteLine("\n===== СТАТИСТИКА ОПЕРАЦИЙ =====");

        Console.WriteLine(
            $"Успешных зарядок: {station.ChargeSuccess}");

        Console.WriteLine(
            $"Успешных калибровок: {station.CalibrationSuccess}");

        Console.WriteLine(
            $"Прерванных ожиданий зарядки: {station.InterruptedCharge}");

        Console.WriteLine(
            $"Прерванных ожиданий калибровки: {station.InterruptedCalibration}");

        Console.WriteLine("\n===== ПОТОКИ =====");

        Console.WriteLine($"В начале: {startWorkers}");
        Console.WriteLine($"В конце: {endWorkers}");
        Console.WriteLine($"Свободных IO-потоков в конце: {endIo}");

        Console.WriteLine(
            $"Время выполнения: {timer.Elapsed}");

        Console.WriteLine(
            $"Проверка суммы статусов: {completed + canceled + faulted} / {cellCount}");

        Console.WriteLine("\n===== СТАТУСЫ ЯЧЕЕК =====");

        foreach (var result in station.Results.OrderBy(x => x.Key))
            Console.WriteLine($"Ячейка {result.Key}: {result.Value}");

        station.Dispose();

        Console.WriteLine("\nСтанция завершила работу.");
    }
}