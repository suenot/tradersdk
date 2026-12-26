using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace TraderSdk;

/// <summary>What a call of the library ended with. The text is JSON.</summary>
internal readonly record struct Answer(int Status, byte[] Text)
{
    /// <summary>The value, or an exception for an error.</summary>
    internal T Read<T>(JsonTypeInfo<T> reader)
    {
        ThrowIfError();
        return JsonSerializer.Deserialize(Text, reader)!;
    }

    internal void ThrowIfError()
    {
        if (Status != Library.Ok)
        {
            throw new ExchangeException(JsonSerializer.Deserialize(Text, Json.Default.ErrorInfo)!);
        }
    }
}

/// <summary>The functions of tradersdk.h that this package uses.</summary>
internal static partial class Library
{
    internal const int Ok = 0;
    internal const int Ended = 3;
    private const int Cancelled = 4;

    private const string Name = "tradersdk";

    static Library() => NativeLibrary.SetDllImportResolver(typeof(Library).Assembly, Find);

    private static nint Find(string name, Assembly assembly, DllImportSearchPath? places)
    {
        var file = Environment.GetEnvironmentVariable("TRADERSDK_LIBRARY");
        // 0 leaves the search to the runtime.
        return name == Name && !string.IsNullOrEmpty(file) ? NativeLibrary.Load(file) : 0;
    }

    /// <summary>A library of another version would be read wrongly.</summary>
    internal static unsafe void CheckVersion()
    {
        var found = Marshal.PtrToStringUTF8((nint)Version());
        if (found != Exchange.SdkVersion)
        {
            throw new InvalidOperationException(
                $"The library tradersdk has version {found}, and this package needs {Exchange.SdkVersion}.");
        }
    }

    internal static unsafe Answer Open(string config, out ulong client)
    {
        ulong number = 0;
        byte* text = null;
        var status = Open(config, &number, &text);
        client = number;
        var answer = new Answer(status, Copy(text));
        Free(text);
        return answer;
    }

    /// <summary>Starts a call at once. The task has its answer.</summary>
    internal static Task<Answer> CallAsync(
        ulong client,
        string method,
        string parameters,
        CancellationToken cancellationToken) =>
        RunAsync(call => Start(client, method, parameters, call), cancellationToken);

    internal static Task<Answer> SubscribeAsync(
        ulong client,
        string stream,
        string parameters,
        CancellationToken cancellationToken) =>
        RunAsync(call => StartStream(client, stream, parameters, call), cancellationToken);

    internal static Task<Answer> NextAsync(ulong events, CancellationToken cancellationToken) =>
        RunAsync(call => StartNext(events, call), cancellationToken);

    private static async Task<Answer> RunAsync(
        Func<nint, ulong> start,
        CancellationToken cancellationToken)
    {
        // The thread of the library must not run the code of the caller.
        var call = new TaskCompletionSource<Answer>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var started = start(GCHandle<TaskCompletionSource<Answer>>.ToIntPtr(new(call)));
        using var registration = cancellationToken.UnsafeRegister(
            static started => Cancel((ulong)started!),
            started);
        var answer = await call.Task.ConfigureAwait(false);
        return answer.Status == Cancelled
            ? throw new OperationCanceledException(cancellationToken)
            : answer;
    }

    /// <summary>The one tradersdk_done of this package. It runs on a thread of the library.</summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void Done(nint context, int status, byte* text)
    {
        // The library calls it once for each call, so the handle ends here.
        using var handle = GCHandle<TaskCompletionSource<Answer>>.FromIntPtr(context);
        handle.Target.SetResult(new Answer(status, Copy(text)));
    }

    private static unsafe byte[] Copy(byte* text) =>
        MemoryMarshal.CreateReadOnlySpanFromNullTerminated(text).ToArray();

    private static unsafe ulong Start(ulong client, string method, string parameters, nint call) =>
        StartCall(client, method, parameters, &Done, call);

    private static unsafe ulong StartStream(ulong client, string stream, string parameters, nint call) =>
        StartSubscribe(client, stream, parameters, &Done, call);

    private static unsafe ulong StartNext(ulong events, nint call) =>
        StartNext(events, &Done, call);

    [LibraryImport(Name, EntryPoint = "tradersdk_version")]
    private static unsafe partial byte* Version();

    [LibraryImport(Name, EntryPoint = "tradersdk_open", StringMarshalling = StringMarshalling.Utf8)]
    private static unsafe partial int Open(string config, ulong* client, byte** answer);

    [LibraryImport(Name, EntryPoint = "tradersdk_close")]
    internal static partial void Close(ulong client);

    [LibraryImport(Name, EntryPoint = "tradersdk_start_call", StringMarshalling = StringMarshalling.Utf8)]
    private static unsafe partial ulong StartCall(
        ulong client,
        string method,
        string parameters,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> done,
        nint context);

    [LibraryImport(Name, EntryPoint = "tradersdk_start_subscribe", StringMarshalling = StringMarshalling.Utf8)]
    private static unsafe partial ulong StartSubscribe(
        ulong client,
        string stream,
        string parameters,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> done,
        nint context);

    [LibraryImport(Name, EntryPoint = "tradersdk_start_next")]
    private static unsafe partial ulong StartNext(
        ulong events,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> done,
        nint context);

    [LibraryImport(Name, EntryPoint = "tradersdk_cancel")]
    private static partial void Cancel(ulong started);

    [LibraryImport(Name, EntryPoint = "tradersdk_close_events")]
    internal static partial void CloseEvents(ulong events);

    [LibraryImport(Name, EntryPoint = "tradersdk_free")]
    private static unsafe partial void Free(byte* text);
}
