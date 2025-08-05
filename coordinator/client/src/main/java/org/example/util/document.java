package org.example.util;

import com.github.javaparser.ParseResult;
import com.google.common.reflect.ClassPath;
import org.example.Main;
import org.example.*;
import org.example.connection.PostgresQueryExecutor;
import org.example.connection.QueryExecutor;
import org.reflections.Reflections;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import com.github.javaparser.JavaParser;
import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.body.MethodDeclaration;


import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

public class document {
    public static void parse() {
        StringBuilder sql = new StringBuilder();

        // Schema definition
        sql.append("""
        DROP TABLE IF EXISTS sub_class;
        DROP TABLE IF EXISTS java_method_param;
        DROP TABLE IF EXISTS java_method;
        DROP TABLE IF EXISTS java_field;
        DROP TABLE IF EXISTS java_class;
        CREATE TABLE java_class (
            id SERIAL PRIMARY KEY,
            class_name TEXT NOT NULL,
            package_name TEXT,
            CONSTRAINT unique_name_pkg UNIQUE(class_name, package_name)
        );

        CREATE TABLE java_field (
            id SERIAL PRIMARY KEY,
            class_id INTEGER REFERENCES java_class(id),
            field_name TEXT NOT NULL,
            field_type TEXT NOT NULL,
            CONSTRAINT unique_field_class UNIQUE(class_id, field_name)
        );

        CREATE TABLE java_method (
            id SERIAL PRIMARY KEY,
            class_id INTEGER REFERENCES java_class(id),
            method_name TEXT NOT NULL,
            return_type TEXT,
            signature TEXT,
            comment TEXT,
            code TEXT,
            CONSTRAINT unique_methodname_class_signature UNIQUE(class_id, method_name, signature)
        );

        CREATE TABLE java_method_param (
            id SERIAL PRIMARY KEY,
            method_id INTEGER REFERENCES java_method(id),
            param_name TEXT NOT NULL,
            param_type TEXT NOT NULL,
            CONSTRAINT unique_method_param UNIQUE(method_id, param_name, param_type)
        );

        CREATE TABLE sub_class (
            id SERIAL PRIMARY KEY,
            super_class TEXT NOT NULL,
            sub_class TEXT NOT NULL,
            imported BOOLEAN NOT NULL DEFAULT FALSE
        );
    """);

        // Process base class and all its subclasses
        Class<?> root = Main.class;
        Set<Class<?>> visited = new HashSet<>();
        processClassRecursive(root, sql, visited);

        //System.out.println( sql );
        // Execute all SQL
        PostgresQueryExecutor executor = new PostgresQueryExecutor();
        try {
            executor.connect();
            for (String stmt : splitSqlStatements(sql.toString())) {
                stmt = stmt.trim();
                if (!stmt.isEmpty()) {
                    executor.execute(stmt);
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
    private static List<String> splitSqlStatements(String sql) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean insideDollarQuote = false;
        String dollarTag = null;

        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);

            if (!insideDollarQuote && c == '$') {
                int start = i;
                int end = sql.indexOf('$', start + 1);
                if (end != -1) {
                    String tag = sql.substring(start, end + 1);
                    int closeTagIndex = sql.indexOf(tag, end + 1);
                    if (closeTagIndex != -1) {
                        insideDollarQuote = true;
                        dollarTag = tag;
                        current.append(tag);
                        i = end + 1;
                        continue;
                    }
                }
            }

            if (insideDollarQuote && sql.startsWith(dollarTag, i)) {
                insideDollarQuote = false;
                dollarTag = null;
            }

            if (!insideDollarQuote && c == ';') {
                statements.add(current.toString().trim());
                current.setLength(0);
            } else {
                current.append(c);
            }

            i++;
        }

        if (current.length() > 0) {
            statements.add(current.toString().trim());
        }

        return statements.stream()
                .filter(s -> !s.isBlank())
                .collect(Collectors.toList());
    }



    private static String escapeSql(String input) {
        return input.replace("'", "''");
    }

    private static String extractMethodCode(Class<?> clazz, String methodName) {
        try {
            String path = "src/main/" + clazz.getName().replace(".", "/") + ".java";

            File sourceFile = Paths.get(path).toFile();

            JavaParser parser = new JavaParser();
            ParseResult<CompilationUnit> result = parser.parse(sourceFile);

            if (result.isSuccessful() && result.getResult().isPresent()) {
                CompilationUnit cu = result.getResult().get();

                for (MethodDeclaration method : cu.findAll(MethodDeclaration.class)) {
                    if (method.getNameAsString().equals(methodName)) {
                        return method.toString();  // Return full method code as string
                    }
                }
            } else {
                System.err.println("Failed to parse file: " + path);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        return "";
    }

    private static void processClassRecursive(Class<?> clazz, StringBuilder sql, Set<Class<?>> visited) {
        System.out.println(clazz.getSimpleName());
        if (visited.contains(clazz) || clazz.isAnonymousClass() || clazz.isPrimitive())
            return;

        visited.add(clazz);

        String className = clazz.getSimpleName();
        String packageName = clazz.getPackageName();

        sql.append("-- Insert into java_class\n");
        sql.append(String.format(
                "INSERT INTO java_class (class_name, package_name) VALUES ('%s', '%s') ON CONFLICT (class_name, package_name) DO NOTHING;\n\n",
                className, packageName
        ));
        String classIdRef = "(SELECT id FROM java_class WHERE class_name = '" + className + "' AND package_name = '" + packageName + "' LIMIT 1)";

        for (Method method : clazz.getDeclaredMethods()) {
            String methodName = method.getName();
            String returnType = method.getGenericReturnType().getTypeName();
            String methodCode = extractMethodCode(clazz, methodName); // Assume helper
            String escapedCode = "$CODE$" + methodCode.replace("$CODE$", "") + "$CODE$";

            String paramSignature = Arrays.stream(method.getParameters())
                    .map(p -> p.getType().getSimpleName())
                    .collect(Collectors.joining(","));

            sql.append("-- Insert into java_method\n");
            sql.append(String.format("""
    INSERT INTO java_method (class_id, method_name, return_type, signature, comment, code)
    VALUES (%s, '%s', '%s', '%s', NULL, NULL)
    ON CONFLICT(class_id, method_name, signature) DO NOTHING;\n
""", classIdRef, escapeSql(methodName), escapeSql(returnType), escapeSql(paramSignature)));

            String methodIdRef = String.format(
                    "(SELECT id FROM java_method WHERE method_name = '%s' AND class_id = %s AND signature = '%s' LIMIT 1)",
                    escapeSql(methodName), classIdRef, paramSignature
            );

            for (Parameter param : method.getParameters()) {
                sql.append("-- Insert into java_method_param\n");
                sql.append(String.format(
                        "INSERT INTO java_method_param (method_id, param_name, param_type)\n" +
                                "VALUES (%s, '%s', '%s') ON CONFLICT (method_id, param_name, param_type) DO NOTHING;\n",
                        methodIdRef, param.getName(), param.getType().getSimpleName()
                ));
            }
        }

        for (Class<?> sub : getReferencedClasses(clazz)) {

            System.out.println("Subclass" + sub.getSimpleName());
            if (!visited.contains(sub)) {

                sql.append("-- Insert into sub_class\n");
                sql.append(String.format(
                        "INSERT INTO sub_class (super_class, sub_class, imported)\n" +
                                "VALUES ('%s', '%s', %s);\n",
                        escapeSql(clazz.getSimpleName()),
                        escapeSql(sub.getSimpleName()),
                        false
                ));

                processClassRecursive(sub, sql, visited);
            }
        }
    }
    public static Set<Class<?>> getSubclasses(Class<?> baseClass, String packageName) {
        Set<Class<?>> subclasses = new HashSet<>();


        System.out.println("Scanning for subclasses of: " + baseClass.getName());

        try (ScanResult scanResult = new ClassGraph()
                .enableClassInfo()
                .acceptPackages(packageName)
                .scan()) {

            for (ClassInfo sub : scanResult.getSubclasses(baseClass.getName())) {
                System.out.println("Found subclass: " + sub.getName());

                subclasses.add(Class.forName(sub.getName()));
            }

        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }

        return subclasses;
    }

    public static Set<Class<?>> getReferencedClasses(Class<?> clazz) {
        Set<Class<?>> referenced = new HashSet<>();

        System.out.println("Scanning for classes reference by: " + clazz.getName());
        for (Field field : clazz.getDeclaredFields()) {
            referenced.add(field.getType());
            System.out.println("Found class: " + field.getName());
        }

        for (Method method : clazz.getDeclaredMethods()) {
            referenced.add(method.getReturnType());
            for (Parameter param : method.getParameters()) {
                referenced.add(param.getType());
            }
        }

        return referenced;
    }
    private static String escapeLatex(String input) {
        if (input == null) return "";
        return input.replace("_", "\\_")
                .replace("&", "\\&")
                .replace("%", "\\%")
                .replace("$", "\\$")
                .replace("#", "\\#")
                .replace("{", "\\{")
                .replace("}", "\\}")
                .replace("~", "\\textasciitilde{}")
                .replace("^", "\\^{}")
                .replace("\\", "\\textbackslash{}");
    }

    private static String escapeLatexCode(String input) {
        return escapeLatex(input).replace("\t", "    ");
    }

    private static String classToLatex(QueryExecutor queryExecutor, int id) {
        StringBuilder latex = new StringBuilder();
        String className = "", packageName = "", description = "";

        try {
            ResultSet rs = (ResultSet) queryExecutor.execute(String.format("""
            SELECT class_name, package_name FROM java_class WHERE id = %d
        """, id));
            if (rs.next()) {
                className = rs.getString("class_name");
                packageName = rs.getString("package_name");
            }

            latex.append("\\newpage\n\n")
                    .append(String.format("\\begin{tcolorbox}[title=Class Information: \\texttt{%s}, colback=white, colframe=black, boxrule=0.5mm, width=\\textwidth, arc=2mm, auto outer arc]\n\n", className));

            latex.append("""
        \\noindent
        \\begin{tabular}{|p{0.45\\textwidth}|p{0.45\\textwidth}|}
            \\hline
            \\hyperlink{contents}{\\textbf{Table of Contents}} & \\hyperlink{ParentClass}{\\textbf{Parent Class}} \\\\
            \\hline
            \\hyperlink{interfac}{\\textbf{Interface}} & \\hyperlink{Subclass}{\\textbf{Subclass}}\\\\
            \\hline
        \\end{tabular}
        
        \\vspace{1em}
        """);

            if (description.isEmpty()) {
                latex.append(String.format("""
        \\centering
        {\\Large \\textbf{%s}}\\\\[0.5ex]
        {\\normalsize \\texttt{%s}}\\\\[0.5ex]
        """, className, packageName ));
            } else {
                latex.append(String.format("""
        \\centering
        {\\Large \\textbf{%s}}\\\\[0.5ex]
        {\\normalsize \\texttt{%s}}\\\\[0.5ex]
        {\\normalsize %s}\\\\[2ex]
        """, className, packageName, description));
            }

            latex.append("""
        \\begin{longtable}{|>{\\centering\\arraybackslash}p{3.5cm} 
                         |>{\\centering\\arraybackslash}p{4cm} 
                         |>{\\centering\\arraybackslash}p{4cm}|}
        \\hline
        \\textbf{Section} & \\textbf{Type} & \\textbf{Name / Details} \\\\
        \\hline
        \\endfirsthead
        
        \\multicolumn{3}{l}{\\textit{Classname Continued}}\\\\
        \\hline
        \\textbf{Section} & \\textbf{Type} & \\textbf{Name / Details} \\\\
        \\hline
        \\endhead
        """);

            latex.append("\\multicolumn{3}{|c|}{\\textbf{Variables}} \\\\\n\\hline\n");
            rs = (ResultSet) queryExecutor.execute(String.format("""
            SELECT field_name, field_type FROM java_field WHERE class_id = %d
        """, id));
            while (rs.next()) {
                latex.append(String.format(" & %s & %s \\\\\n\\hline\n",
                        escapeLatex(rs.getString("field_type")),
                        escapeLatex(rs.getString("field_name"))));
            }

            latex.append("\\multicolumn{3}{|c|}{\\textbf{Methods}} \\\\\n\\hline\n");
            rs = (ResultSet) queryExecutor.execute(String.format("""
            SELECT id, method_name, return_type FROM java_method WHERE class_id = %d
        """, id));
            while (rs.next()) {
                int methodId = rs.getInt("id");
                String methodName = rs.getString("method_name");
                String returnType = rs.getString("return_type");

                StringBuilder params = new StringBuilder();
                ResultSet paramRS = (ResultSet) queryExecutor.execute(String.format("""
                SELECT param_name, param_type FROM java_method_param WHERE method_id = %d
            """, methodId));
                while (paramRS.next()) {
                    params.append(escapeLatex(paramRS.getString("param_type")))
                            .append(" ")
                            .append(escapeLatex(paramRS.getString("param_name")))
                            .append(", ");
                }
                if (params.length() > 0) params.setLength(params.length() - 2); // remove trailing comma

                latex.append(String.format("\\hyperlink{fctlink}{%s} & %s & %s \\\\\n\\hline\n",
                        escapeLatex(methodName),
                        escapeLatex(returnType),
                        escapeLatex(params.toString())));
            }

            latex.append("\\multicolumn{3}{|c|}{\\textbf{Subclasses}} \\\\\n\\hline\n");
            rs = (ResultSet) queryExecutor.execute(String.format("""
            SELECT sub_class FROM sub_class WHERE super_class = '%s'
        """, className));
            while (rs.next()) {
                latex.append(String.format("\\hyperlink{class}{%s} & & \\\\\n\\hline\n",
                        escapeLatex(rs.getString("sub_class"))));
            }

            latex.append("\\end{longtable}\n\n\\end{tcolorbox}\n");

        } catch (SQLException e) {
            e.printStackTrace();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return latex.toString();
    }
    private static String fctToLatex(QueryExecutor queryExecutor, int fctId) {
        StringBuilder latex = new StringBuilder();

        try {
            ResultSet rs = (ResultSet) queryExecutor.execute(String.format("""
            SELECT method_name, return_type, comment, code
            FROM java_method
            WHERE id = %d
        """, fctId));

            if (!rs.next()) return "";

            String methodName = rs.getString("method_name");
            String returnType = rs.getString("return_type");
            String comment = rs.getString("comment");
            String code = rs.getString("code");

            methodName = escapeLatex(methodName);
            returnType = escapeLatex(returnType);
            comment = escapeLatex(comment != null ? comment : "No description.");
            code = escapeLatexCode(code);
            latex.append("""
\\newpage
\\begin{tcolorbox}[title=Function: \\texttt{%s}, colback=white, colframe=black, boxrule=0.5mm, width=\\textwidth, arc=2mm, auto outer arc]

%% Top Navigation Table
\\noindent
\\begin{tabular}{|p{0.45\\textwidth}|p{0.45\\textwidth}|}
    \\hline
    \\hyperlink{contents}{\\textbf{Table of Contents}} & \\hyperlink{ParentClass}{\\textbf{Parent Class}} \\\\
    \\hline
\\end{tabular}

\\vspace{1em}

%% Function Description
\\textbf{Description:} %s \\\\
\\vspace{1em}

%% Java Code Block with Page Break Support
\\begin{lstlisting}[caption={Java Implementation of %s}, breaklines=true, breakatwhitespace=true, postbreak=\\mbox{\\textcolor{red}{$\\hookrightarrow$}\\space}]
%s
\\end{lstlisting}

%% Continuation message (only shown if code is long enough to break page)
\\newpage
\\noindent
\\textbf{Function \\texttt{%s} continued...}
\\vspace{1em}

\\begin{tabular}{lc}
    \\textbf{Used by :} &\\\\
    & \\hyperlink{fct}{NAME} \\\\
    &\\\\
    \\textbf{Uses : } & \\\\
    & \\hyperlink{fct}{NAME} \\\\
\\end{tabular}

\\end{tcolorbox}
""".formatted(methodName, comment, methodName, code, methodName));



        } catch (SQLException e) {
            e.printStackTrace();
            return "% Error generating LaTeX for function ID: " + fctId;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return latex.toString();
    }


    private static void exportToLatex(QueryExecutor queryExecutor, String author, String docname, String builddir) {
        try {
            File baseDir = new File(builddir);
            File classDir = new File(baseDir, "src");
            if (!classDir.exists()) classDir.mkdirs();

            FileWriter mainFile = new FileWriter(new File(baseDir, "main.tex"));

            mainFile.write(String.format("""
        \\documentclass[12pt]{article}

        %% Packages
        \\usepackage[utf8]{inputenc}
        \\usepackage[T1]{fontenc}
        \\usepackage{lmodern}
        \\usepackage{hyperref}
        \\usepackage{geometry}
        \\usepackage{listings}
        \\usepackage{xcolor}
        \\usepackage{longtable}
        \\usepackage{booktabs}
        \\usepackage{tcolorbox}
        \\usepackage{caption}
        \\usepackage{array}
        \\usepackage{graphicx}
        \\usepackage{float} 
        \\geometry{margin=1in}

        \\lstdefinelanguage{Java}{
          morekeywords={public,private,protected,static,final,class,void,int,double,if,else,for,while,return,new},
          sensitive=true,
          morecomment=[l]{//},
          morecomment=[s]{/*}{*/},
          morestring=[b]",
        }

        \\lstset{
          language=Java,
          basicstyle=\\ttfamily\\small,
          keywordstyle=\\color{blue}\\bfseries,
          commentstyle=\\color{gray},
          stringstyle=\\color{orange},
          tabsize=4,
          breaklines=true,
          showstringspaces=false,
          frame=single,
          backgroundcolor=\\color{gray!5}
        }

        %% Hyperref setup
        \\hypersetup{
            colorlinks=true,
            linkcolor=blue,
            citecolor=blue,
            urlcolor=blue,
            pdftitle={%s},
            pdfauthor={%s},
            pdfkeywords={Java, Documentation, Auto-generated},
        }

        %% Title
        \\title{%s}
        \\author{%s}
        \\date{\\today}

        \\begin{document}
        \\maketitle
        \\newpage
        \\hypertarget{contents}{}
        \\tableofcontents
        \\newpage
        """, docname, author, docname, author));

            ResultSet classRS = (ResultSet) queryExecutor.execute("""
            SELECT id, class_name
            FROM java_class
            ORDER BY CASE WHEN class_name = 'Main' THEN 0 ELSE 1 END, class_name
        """);

            List<Integer> classIds = new ArrayList<>();
            FileWriter classSection = new FileWriter(new File(classDir, "java_class.tex"));
            classSection.write("\\section{Classes}\n");

            while (classRS.next()) {
                int id = classRS.getInt("id");
                String className = classRS.getString("class_name");
                classIds.add(id);

                String classLatex = classToLatex(queryExecutor, id);
                String fileName = "class_" + className + ".tex";

                FileWriter writer = new FileWriter(new File(classDir, fileName));
                writer.write(classLatex);
                writer.close();

                classSection.write("\\subsection{" + className + "}\n");
                classSection.write("\\hypertarget{class" + className + "}{}\n");
                classSection.write("\\input{src/class_" + className + ".tex}\n\n");
            }
            classSection.close();

            ResultSet fctRS = (ResultSet) queryExecutor.execute("""
            SELECT id, method_name
            FROM java_method
            ORDER BY method_name
        """);

            FileWriter fctSection = new FileWriter(new File(classDir, "java_fct.tex"));
            fctSection.write("\\section{Functions}\n");

            while (fctRS.next()) {
                int id = fctRS.getInt("id");
                String methodName = fctRS.getString("method_name");
                String fileName = "fct_" + methodName + ".tex";

                String fctLatex = fctToLatex(queryExecutor, id);

                FileWriter writer = new FileWriter(new File(classDir, fileName));
                writer.write(fctLatex);
                writer.close();

                fctSection.write("\\subsection{" + methodName + "}\n");
                fctSection.write("\\hypertarget{fct" + methodName + "}{}\n");
                fctSection.write("\\input{src/fct_" + methodName + ".tex}\n\n");
            }
            fctSection.close();

            mainFile.write("""
        %% Include files from the src/ folder
        \\input{src/java_class.tex}
        \\input{src/java_fct.tex}
        \\end{document}
        """);

            mainFile.close();
            System.out.println("LaTeX export completed at: " + builddir + "/main.tex");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }



    public static void main(String[] args) throws Exception {
        parse();

        PostgresQueryExecutor queryExecutor = new PostgresQueryExecutor();
        queryExecutor.connect();
        exportToLatex(queryExecutor, "Felix", "Client Code Documentation", "/home/felix/Documents/tuBerlin/hws24/ba/thesis_ds2db-vv/thesis/9_appendix/client");
    }

}
