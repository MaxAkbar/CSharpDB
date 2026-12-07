using Cronos;
using CSharpDB.Client.Jobs;

namespace CSharpDB.Jobs;

public static class JobScheduleEvaluator
{
    public static void Validate(JobSchedule schedule)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        if (!Enum.IsDefined(schedule.Kind)) throw new ArgumentException("Unknown schedule kind.");
        _ = TimeZoneInfo.FindSystemTimeZoneById(schedule.TimeZoneId);
        if (schedule.Hour is < 0 or > 23 || schedule.Minute is < 0 or > 59)
            throw new ArgumentException("Choose a valid hour and minute.");
        if (schedule.Kind == JobScheduleKind.Interval && schedule.IntervalMinutes < 1)
            throw new ArgumentException("Intervals must be at least one minute.");
        if (schedule.Kind == JobScheduleKind.Weekly &&
            (schedule.Weekdays is null || schedule.Weekdays.Length == 0 || schedule.Weekdays.Any(d => !Enum.IsDefined(d))))
            throw new ArgumentException("Select at least one valid weekday.");
        if (schedule.Kind is JobScheduleKind.Daily or JobScheduleKind.Weekly or JobScheduleKind.Cron)
            _ = Expression(schedule);
    }

    public static DateTimeOffset? Next(JobSchedule schedule, DateTimeOffset after, bool inclusive = false)
    {
        Validate(schedule);
        after = after.ToUniversalTime();
        var anchor = schedule.AnchorUtc.ToUniversalTime();
        if (schedule.Kind == JobScheduleKind.Once)
            return anchor > after || (inclusive && anchor == after) ? anchor : null;
        if (schedule.Kind == JobScheduleKind.Interval)
        {
            if (after < anchor) return anchor;
            long ticks = TimeSpan.FromMinutes(schedule.IntervalMinutes).Ticks;
            long elapsed = (after - anchor).Ticks;
            long steps = elapsed / ticks + (inclusive && elapsed % ticks == 0 ? 0 : 1);
            return anchor.AddTicks(checked(steps * ticks));
        }
        return Expression(schedule).GetNextOccurrence(after, TimeZoneInfo.FindSystemTimeZoneById(schedule.TimeZoneId), inclusive)?.ToUniversalTime();
    }

    public static IReadOnlyList<DateTimeOffset> Preview(JobSchedule schedule, DateTimeOffset after, int count = 5)
    {
        var times = new List<DateTimeOffset>();
        for (int i = 0; i < count; i++)
        {
            var next = Next(schedule, after, i == 0);
            if (next is null) break;
            times.Add(next.Value);
            after = next.Value;
        }
        return times;
    }

    // Find the last due occurrence by binary search in time, avoiding enumerating years
    // of minute-level misfires after a portable database has been inactive.
    public static DateTimeOffset LastDue(JobSchedule schedule, DateTimeOffset first, DateTimeOffset now)
    {
        long low = first.UtcTicks, high = now.UtcTicks;
        var result = first;
        while (low <= high)
        {
            long mid = low + (high - low) / 2;
            var candidate = Next(schedule, new DateTimeOffset(mid, TimeSpan.Zero), true);
            if (candidate is { } due && due <= now)
            { result = due; low = due.UtcTicks + 1; }
            else high = mid - 1;
        }
        return result;
    }

    private static CronExpression Expression(JobSchedule schedule)
    {
        string cron = schedule.Kind switch
        {
            JobScheduleKind.Daily => $"{schedule.Minute} {schedule.Hour} * * *",
            JobScheduleKind.Weekly => $"{schedule.Minute} {schedule.Hour} * * {string.Join(',', schedule.Weekdays.Select(d => (int)d).Distinct().Order())}",
            _ => schedule.Cron
        };
        if (string.IsNullOrWhiteSpace(cron) || cron.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length != 5 ||
            cron.Contains('@') || System.Text.RegularExpressions.Regex.IsMatch(cron, @"\bH\b", System.Text.RegularExpressions.RegexOptions.IgnoreCase))
            throw new ArgumentException("Use five-field cron (minute hour day month weekday), without seconds, macros, or jitter.");
        return CronExpression.Parse(cron, CronFormat.Standard);
    }
}
