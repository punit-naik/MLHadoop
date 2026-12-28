import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

public class get_unique_users {

    public ArrayList<Integer> get(List<String> vals, int count) {
        TreeSet<Integer> users = new TreeSet<>();
        int limit = Math.min(count, vals.size());
        for (int i = 0; i < limit; i++) {
            String[] tokens = vals.get(i).trim().split(",");
            if (tokens.length >= 1) {
                users.add(Integer.parseInt(tokens[0].trim()));
            }
        }
        return new ArrayList<>(users);
    }

    public ArrayList<Integer> get(ArrayList<String> vals, int count) {
        return get((List<String>) vals, count);
    }
}
