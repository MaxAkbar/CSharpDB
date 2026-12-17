namespace CSharpDB.Client.Jobs;
public sealed record JobActivationRequest(bool Activated);
public sealed record JobEnabledRequest(bool Enabled);
public sealed record JobRunNowRequest(string RequestKey);
