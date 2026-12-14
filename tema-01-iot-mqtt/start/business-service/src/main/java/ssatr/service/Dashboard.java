package ssatr.service;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Ultima stare cunoscută a fiecărui device: ultima temperatură, momentul
 * ultimului mesaj, numărul de alarme etc.
 *
 * Este actualizată de thread-urile MessageProcessor și citită de CommandConsole,
 * deci accesul trebuie sincronizat.
 */
public class Dashboard {

    private final Map<String, DeviceState> devices = new LinkedHashMap<>();

    private static class DeviceState {
        private Double temperature;
        private long lastMessageTimestamp;
        private int alarmCount;
    }

    public synchronized void updateTelemetry(String deviceId, long timestamp, double temperature) {
        DeviceState state = devices.computeIfAbsent(deviceId, ignored -> new DeviceState());
        state.temperature = temperature;
        state.lastMessageTimestamp = timestamp;
    }

    public synchronized void updateAlarm(String deviceId, long timestamp, double temperature) {
        DeviceState state = devices.computeIfAbsent(deviceId, ignored -> new DeviceState());
        state.temperature = temperature;
        state.lastMessageTimestamp = timestamp;
        state.alarmCount++;
    }

    public synchronized void updateStatus(String deviceId, long timestamp) {
        DeviceState state = devices.computeIfAbsent(deviceId, ignored -> new DeviceState());
        state.lastMessageTimestamp = timestamp;
    }

    /** Afișează un tabel cu starea tuturor device-urilor. */
    public synchronized void print() {
        System.out.println("DEVICE     TEMP    ULTIMUL MESAJ   ALARME");
        for (Map.Entry<String, DeviceState> entry : devices.entrySet()) {
            DeviceState state = entry.getValue();
            String temperature = state.temperature == null
                    ? "-"
                    : String.format(Locale.US, "%.2f", state.temperature);
            long ageSeconds = state.lastMessageTimestamp == 0
                    ? 0
                    : Math.max(0, (System.currentTimeMillis() - state.lastMessageTimestamp) / 1000);

            System.out.printf(Locale.US, "%-10s %-7s acum %-10d %d%n",
                    entry.getKey(), temperature, ageSeconds, state.alarmCount);
        }
        if (devices.isEmpty()) {
            System.out.println("(niciun device nu a trimis mesaje)");
        }
    }
}
