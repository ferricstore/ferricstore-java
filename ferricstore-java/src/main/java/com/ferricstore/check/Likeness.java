package com.ferricstore.check;

/** Says how much two texts are like each other. */
final class Likeness {
    private Likeness() {}

    /** It is 1 for the same text, and 0 for texts that have nothing in common. */
    static double of(String first, String second) {
        if (first.isEmpty() || second.isEmpty()) {
            return 0;
        }
        int width = second.length() + 1;
        int[][] same = new int[first.length() + 1][width];
        for (int row = 1; row <= first.length(); row++) {
            for (int column = 1; column < width; column++) {
                same[row][column] =
                        first.charAt(row - 1) == second.charAt(column - 1)
                                ? same[row - 1][column - 1] + 1
                                : Math.max(same[row][column - 1], same[row - 1][column]);
            }
        }
        return 2.0 * same[first.length()][second.length()] / (first.length() + second.length());
    }
}
